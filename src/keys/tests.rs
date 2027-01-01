//! KU-L2 tests (KU design §7.1, §7.8). Spec-governed tests quote their KS rows (§7.0.5).

use super::resolve::Clock;
use super::*;
use crate::aacs::content::{ALIGNED_UNIT_LEN, encrypt_unit};
use crate::aacs::mkb::AacsVersion;
use crate::aacs::types::UnitKey;
use crate::disc::{DiscRegion, DiscTitle, Extent};
use crate::keysource::{KeySource, ResolveCtx};
use crate::test_util::{
    BdFile, CountingSource, EncryptedBdImage, MemSource, ReadLog, aacs_state, encrypted_bd_image,
    unit_key_ro,
};
use std::cell::Cell;
use std::sync::Mutex;
use std::time::Duration;

#[path = "tests/clear_names_tests.rs"]
mod clear_names;

const K1: [u8; 16] = *b"\xA1KU-L2 key one!!";
const K2: [u8; 16] = *b"\xB2KU-L2 key two!!";
const K3: [u8; 16] = *b"\xC3KU-L2 key 3333!";
const WRONG: [u8; 16] = *b"\xD4KU-L2 wrong key";
const F1: [u8; 16] = *b"\xE5KU-L2 forensic1";
const F2: [u8; 16] = *b"\xF6KU-L2 forensic2";
const ALT: [u8; 16] = *b"\x07KU-L2 alternate";
const VID: [u8; 16] = *b"\x5AKU-L2 volumeID!";
const HASH: &str = "0x00112233445566778899aabbccddeeff00112233";

// ── Fixtures ────────────────────────────────────────────────────────────────

struct Fx {
    img: EncryptedBdImage,
    disc: Disc,
}

impl Fx {
    // `(start, sectors)` of file `i`.
    fn file(&self, i: usize) -> (u32, u32) {
        self.img.files[i]
    }
    // LBA of unit `u` of file `i`.
    fn unit(&self, i: usize, u: u32) -> u32 {
        self.file(i).0 + u * 3
    }
    fn plain(&self, lba: u32, units: u32) -> Vec<u8> {
        let at = lba as usize * 2048;
        masked(&self.img.plain[at..at + units as usize * ALIGNED_UNIT_LEN])
    }
    fn raw(&self, lba: u32, units: u32) -> Vec<u8> {
        let at = lba as usize * 2048;
        self.img.image[at..at + units as usize * ALIGNED_UNIT_LEN].to_vec()
    }
    // Re-encrypt unit `u` of file `i` under `key` (plain unit, CPI 11₂).
    fn reencrypt(&mut self, i: usize, u: u32, key: &[u8; 16]) {
        let at = self.unit(i, u) as usize * 2048;
        let mut unit = self.img.plain[at..at + ALIGNED_UNIT_LEN].to_vec();
        unit.chunks_mut(192).for_each(|p| p[0] |= 0xC0);
        assert!(encrypt_unit(&mut unit, key));
        self.img.image[at..at + ALIGNED_UNIT_LEN].copy_from_slice(&unit);
    }
    fn source(&self) -> Faulty {
        Faulty::new(MemSource::new(self.img.image.clone()))
    }
}

// Byte 0 of each source packet masked to its ATS bits (CPI cleared on decrypt, KS-5).
fn masked(b: &[u8]) -> Vec<u8> {
    let mut v = b.to_vec();
    v.chunks_mut(192).for_each(|p| p[0] &= 0x3F);
    v
}

fn stream(n: usize, units: u32, key: Option<[u8; 16]>) -> BdFile {
    BdFile::new(format!("BDMV/STREAM/{n:05}.m2ts"), units * 3, key)
}

// A BD disc over `files` (stream files first), declaring `declared` CPS units, whose
// title `t` plays the files `titles[t]` in order.
fn fixture(files: &[BdFile], declared: usize, titles: &[&[usize]]) -> Fx {
    let uk_ro = unit_key_ro(
        AacsVersion::V10,
        &vec![[0xEE; 16]; declared],
        &vec![1u16; titles.len().max(1)],
    );
    let img = encrypted_bd_image(files, &uk_ro);
    let disc = disc_over(&img, &uk_ro, titles, DiscFormat::BluRay);
    Fx { img, disc }
}

fn disc_over(
    img: &EncryptedBdImage,
    uk_ro: &[u8],
    titles: &[&[usize]],
    format: DiscFormat,
) -> Disc {
    let titles = titles
        .iter()
        .enumerate()
        .map(|(t, files)| {
            let extents: Vec<Extent> = files
                .iter()
                .map(|&f| Extent {
                    start_lba: img.files[f].0,
                    sector_count: img.files[f].1,
                })
                .collect();
            DiscTitle {
                selection_evidence: Default::default(),
                playlist: format!("{t:05}.mpls"),
                size_bytes: extents.iter().map(|e| e.sector_count as u64 * 2048).sum(),
                extents,
                ..DiscTitle::empty()
            }
        })
        .collect();
    let capacity = (img.image.len() / 2048) as u32;
    Disc {
        volume_id: "KU_L2".into(),
        meta_title: None,
        format,
        capacity_sectors: capacity,
        capacity_bytes: capacity as u64 * 2048,
        layers: 1,
        titles,
        region: DiscRegion::Free,
        aacs: Some(
            aacs_state()
                .disc_hash(HASH)
                .volume_id(VID)
                .uk_ro(uk_ro.to_vec())
                .build(),
        ),
        css: None,
        encrypted: true,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: if format == DiscFormat::HdDvd {
            ContentFormat::MpegPs
        } else {
            ContentFormat::BdTs
        },
    }
}

/// A random-access source whose reads fail over any `dead` range (media damage). The
/// ranges can change between passes (a recovered sector).
#[derive(Clone)]
struct Faulty {
    inner: MemSource,
    dead: Arc<Mutex<Vec<(u32, u32)>>>,
    halt_after: Option<(Halt, Arc<Mutex<u32>>)>,
    // Dead ranges fail as a gone source, not a media fault.
    fatal: bool,
}

impl Faulty {
    fn new(inner: MemSource) -> Self {
        Faulty {
            inner,
            dead: Arc::default(),
            halt_after: None,
            fatal: false,
        }
    }
    fn kill(&self, start: u32, end: u32) {
        self.dead.lock().unwrap().push((start, end));
    }
    fn heal(&self) {
        self.dead.lock().unwrap().clear();
    }
}

impl SectorSource for Faulty {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        if let Some((h, left)) = &self.halt_after {
            let mut n = left.lock().unwrap();
            if *n == 0 {
                h.cancel();
            } else {
                *n -= 1;
            }
        }
        let end = lba + count as u32;
        if self
            .dead
            .lock()
            .unwrap()
            .iter()
            .any(|&(s, e)| s < end && lba < e)
        {
            if self.fatal {
                return Err(Error::SourceTerminated);
            }
            return Err(Error::DiscRead {
                sector: lba as u64,
                status: None,
                sense: None,
            });
        }
        self.inner.read_sectors(lba, count, buf, r)
    }
}

/// A source that is not random access (a prefetcher's contract).
struct NoSeek(MemSource);

impl SectorSource for NoSeek {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        self.0.read_sectors(lba, count, buf, r)
    }
    fn random_access(&self) -> bool {
        false
    }
}

// ── Fake key sources ────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
struct Call {
    who: &'static str,
    samples: usize,
    // The sample units the request carried.
    units: Vec<Vec<u8>>,
    vid: Option<[u8; 16]>,
    forensic: bool,
    at: Duration,
}

#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Call>>>);

impl Calls {
    fn of(&self, who: &str) -> Vec<Call> {
        let calls = self.0.lock().unwrap();
        calls.iter().filter(|c| c.who == who).cloned().collect()
    }
    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

/// A fake clock (Stop §5.0: time injected, no real sleeps). `cancel_at` cancels a halt
/// once the clock reaches it (a Stop during a backoff wait).
#[derive(Default)]
struct FakeClock {
    now: Mutex<Duration>,
    cancel_at: Option<(Duration, Halt)>,
}

impl Clock for FakeClock {
    fn now(&self) -> Duration {
        *self.now.lock().unwrap()
    }
    fn sleep(&self, d: Duration, halt: &Halt) -> Result<()> {
        let mut now = self.now.lock().unwrap();
        *now += d;
        if let Some((at, h)) = &self.cancel_at
            && *now >= *at
        {
            h.cancel();
        }
        halt.check()
    }
}

// How a fake source answers.
#[derive(Clone)]
enum Answer {
    /// Every held key (a keydb).
    All,
    /// Only the held keys that open one of the samples (an online service).
    Matching,
    /// Only the held keys that open every sample.
    OpensAll,
}

#[derive(Clone)]
struct Spec {
    who: &'static str,
    dependent: bool,
    keys: Vec<[u8; 16]>,
    fmts: Vec<[u8; 16]>,
    // The online service only returns the full set for its held index-1 phase.
    match_fmts_phase: bool,
    answer: Answer,
    calls: Calls,
    clock: Option<Arc<FakeClock>>,
    // Transport failures (no answer) while the fake clock is before this.
    down_until: Option<Duration>,
    // Answered with this failure (e.g. a 5xx): not transport class.
    fails: Option<fn() -> Error>,
    cancel: Option<Halt>,
    // A keydb that matched the disc and holds a Media Key but got no VID (J23).
    no_vid: bool,
    // A source that derives keys from the VID it is sent (J23).
    uses_vid: bool,
}

impl Spec {
    fn keydb(keys: &[[u8; 16]], calls: &Calls) -> Self {
        Spec {
            who: "keydb",
            dependent: false,
            keys: keys.to_vec(),
            fmts: Vec::new(),
            match_fmts_phase: false,
            answer: Answer::All,
            calls: calls.clone(),
            clock: None,
            down_until: None,
            fails: None,
            cancel: None,
            no_vid: false,
            uses_vid: false,
        }
    }
    fn online(keys: &[[u8; 16]], calls: &Calls) -> Self {
        Spec {
            who: "online",
            dependent: true,
            answer: Answer::Matching,
            ..Self::keydb(keys, calls)
        }
    }
}

struct Fake {
    spec: Spec,
    transport: Cell<bool>,
}

impl Fake {
    fn record(&self, ctx: &dyn ResolveCtx, forensic: bool) -> Result<Vec<[u8; 16]>> {
        let at = self.spec.clock.as_ref().map_or(Duration::ZERO, |c| c.now());
        let samples = ctx.samples(usize::MAX).unwrap_or_default();
        self.spec.calls.0.lock().unwrap().push(Call {
            who: self.spec.who,
            samples: samples.len(),
            units: samples.clone(),
            vid: ctx.vid().map(|v| v.0),
            forensic,
            at,
        });
        if let Some(h) = &self.spec.cancel {
            h.cancel();
        }
        self.transport.set(false);
        if self.spec.down_until.is_some_and(|d| at < d) {
            self.transport.set(true);
            return Err(Error::KeyServiceUnavailable);
        }
        if let Some(f) = self.spec.fails {
            return Err(f());
        }
        let held = if forensic {
            &self.spec.fmts
        } else {
            &self.spec.keys
        };
        Ok(match self.spec.answer {
            _ if forensic && self.spec.match_fmts_phase => {
                if held
                    .first()
                    .is_some_and(|key| samples.iter().all(|s| opens(s, key)))
                {
                    held.clone()
                } else {
                    Vec::new()
                }
            }
            // KS-26 (evidence): an index-1 anchor gets the whole forensic set.
            _ if forensic => held.clone(),
            Answer::All => held.clone(),
            Answer::Matching => held
                .iter()
                .filter(|k| samples.iter().any(|s| opens(s, k)))
                .copied()
                .collect(),
            Answer::OpensAll => held
                .iter()
                .filter(|k| samples.iter().all(|s| opens(s, k)))
                .copied()
                .collect(),
        })
    }
}

fn opens(unit: &[u8], key: &[u8; 16]) -> bool {
    let mut u = unit.to_vec();
    crate::aacs::content::decrypt_unit(&mut u, key);
    crate::aacs::content::is_clean(&u, ContentFormat::BdTs)
}

impl KeySource for Fake {
    fn get_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
        let keys = self.record(ctx, false)?;
        Ok(keys
            .iter()
            .enumerate()
            .map(|(i, k)| UnitKey::new(i as u32, *k))
            .collect())
    }
    fn get_fmts_indexes(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
        let keys = self.record(ctx, true)?;
        Ok(keys
            .iter()
            .enumerate()
            .map(|(i, k)| UnitKey::new(i as u32, *k))
            .collect())
    }
    fn resolve_unit_keys(
        &self,
        ctx: &dyn ResolveCtx,
    ) -> Result<crate::keysource::UnitKeyResolution> {
        let keys = self.get_unit_keys(ctx)?;
        let (matched, miss_path) = match self.spec.no_vid {
            true => (true, vec![crate::aacs::trace::KeyNode::NoVid]),
            false => (false, Vec::new()),
        };
        Ok(crate::keysource::UnitKeyResolution {
            keys,
            matched,
            miss_path,
            ..Default::default()
        })
    }
    fn label(&self) -> &'static str {
        self.spec.who
    }
    fn answer_depends_on_samples(&self) -> bool {
        self.spec.dependent
    }
    fn uses_vid(&self) -> bool {
        self.spec.uses_vid
    }
    fn last_failure_was_transport(&self) -> bool {
        self.transport.get()
    }
}

fn factory(specs: &[Spec]) -> KeySourceFactory {
    let specs = specs.to_vec();
    Arc::new(move || {
        specs
            .iter()
            .map(|s| {
                Box::new(Fake {
                    spec: s.clone(),
                    transport: Cell::new(false),
                }) as Box<dyn KeySource>
            })
            .collect()
    })
}

fn resolve_with(
    fx: &Fx,
    reader: &mut dyn SectorSource,
    scope: KeyScope,
    specs: &[Spec],
    opts: AcquireOptions,
    clock: &dyn Clock,
) -> Result<KeyRing> {
    resolve_halted(fx, reader, scope, specs, opts, clock, &Halt::new())
}

// `resolve_with` under the run's stop token `halt`.
fn resolve_halted(
    fx: &Fx,
    reader: &mut dyn SectorSource,
    scope: KeyScope,
    specs: &[Spec],
    opts: AcquireOptions,
    clock: &dyn Clock,
    halt: &Halt,
) -> Result<KeyRing> {
    let f = factory(specs);
    let ctx = crate::ctx::Ctx::new(halt.clone());
    let ev = KeyEvidence::from_disc(&fx.disc, reader, scope, &ctx)?;
    super::resolve::acquire(&ev, &mut Sampler::new(reader), &f, opts, &ctx, clock).map(|r| r.keys)
}

fn resolve(fx: &Fx, scope: KeyScope, specs: &[Spec]) -> Result<KeyRing> {
    resolve_with(
        fx,
        &mut fx.source(),
        scope,
        specs,
        AcquireOptions::default(),
        &FakeClock::default(),
    )
}

fn code<T>(r: Result<T>) -> u16 {
    match r {
        Ok(_) => panic!("expected a refusal, got Ok"),
        Err(e) => e.code(),
    }
}

// Read `units` units of file `i` from unit `u` through `r` (anchored at the file start).
fn read<S: SectorSource>(r: &mut S, fx: &Fx, i: usize, u: u32, units: u32) -> Result<Vec<u8>> {
    r.set_unit_base(fx.file(i).0);
    let mut buf = vec![0u8; units as usize * ALIGNED_UNIT_LEN];
    let n = r.read_sectors(fx.unit(i, u), (units * 3) as u16, &mut buf, true)?;
    assert_eq!(
        n,
        buf.len(),
        "a satisfied read returns Ok(n) for the whole request"
    );
    Ok(masked(&buf))
}

// A caller bug refuses with E7013 (KU §6), in debug and release builds alike.
fn caller_bug<T>(f: impl FnOnce() -> Result<T>) {
    assert_eq!(code(f()), crate::error::E_DECRYPT_FAILED);
}

const E7013: u16 = crate::error::E_DECRYPT_FAILED;
const E7022: u16 = crate::error::E_NO_DISC_KEY;
const E7026: u16 = crate::error::E_FMTS_KEY_MISSING;
const E7028: u16 = crate::error::E_KEY_SERVICE_UNAVAILABLE;
const E7032: u16 = crate::error::E_WHOLE_DISC_KEY_MISSING;

// Two stream files, A under K1 and B under K2, two declared CPS units, title i = file i.
fn two_units() -> Fx {
    fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0], &[1]],
    )
}

// ── §7.1: verdicts, n_decl, sources ─────────────────────────────────────────

/// LK1 (K-1, the garbled-MKV case). KS-14 [BD] §3.9.3: "Num_of_CPS_Unit field (16 bits)
/// indicates the number of CPS Units on the disc"; KS-10 §3.9.2: "All AV stream files that
/// are referred to by one Title are included in the same CPS Unit". Two declared, only K1
/// held: title B's file is unopened, so B refuses up front (E7022), never keyed with K1.
#[test]
fn one_of_two_declared_keys_refuses_the_other_units_title() {
    let fx = two_units();
    let calls = Calls::default();
    let r = resolve(
        &fx,
        KeyScope::Titles(vec![1]),
        &[Spec::keydb(&[K1], &calls)],
    );
    assert_eq!(code(r), E7022);
}

/// LK2 (guard). A missing key for a title outside the scope never refuses; one request.
#[test]
fn missing_key_for_an_unselected_title_does_not_block() {
    let fx = two_units();
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    )
    .expect("title A is keyed");
    assert_eq!(set.source_requests(), 1);
    assert_eq!(calls.len(), 1);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 10).unwrap(),
        fx.plain(fx.unit(0, 0), 10)
    );
}

/// LK3 (K-1). KS-14: one declared CPS unit and the only held key opens none of the
/// ciphertext → E7013, never garbage.
#[test]
fn single_declared_unit_wrong_key_refuses_e7013() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let calls = Calls::default();
    let r = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[WRONG], &calls)],
    );
    assert_eq!(code(r), E7013);
}

/// LK4. KS-14 [BD] §3.9.3: "Num_of_CPS_Unit field (16 bits) indicates the number of CPS Units
/// on the disc". One declared unit is trusted: the key that opens the main title keys every
/// piece, including one with no readable unit at resolve, which reads under it once healed.
#[test]
fn single_declared_unit_keys_every_piece() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K1))],
        1,
        &[&[0, 1]],
    );
    let src = fx.source();
    let (b, n) = fx.file(1);
    src.kill(b, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    assert!(
        set.lazy().is_empty(),
        "the declared unit keys B without reading it"
    );
    assert_eq!(set.status().keyed, 2);
    src.heal();
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(read(&mut r, &fx, 1, 0, 10).unwrap(), fx.plain(b, 10));
}

/// LK5 (K-1). KS-14, KS-10: the count of held keys never decides coverage. Two declared,
/// one held: proven on every piece → Ok; a piece it does not open, with nothing from the
/// source → E7022.
#[test]
fn held_count_never_decides_coverage() {
    let both_k1 = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K1))],
        2,
        &[&[0, 1]],
    );
    let calls = Calls::default();
    let set = resolve(
        &both_k1,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    );
    assert_eq!(set.expect("proven everywhere").status().keyed, 2);

    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    let r = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls), Spec::online(&[], &calls)],
    );
    assert_eq!(code(r), E7022);
}

/// LK6 (K-11). KS-10, KS-1 [BD] §3.10.1: "encryption is applied to every Aligned Unit in
/// the file". A damaged file never inherits its neighbour's key: it is Lazy, proves K2 from
/// the pool on read, or stops.
#[test]
fn damaged_extent_never_inherits_neighbour_key() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    let (b, n) = fx.file(1);
    let calls = Calls::default();
    for (pool, proves) in [(vec![K1, K2], true), (vec![K1], false)] {
        let src = fx.source();
        src.kill(b, b + n);
        let set = resolve_with(
            &fx,
            &mut src.clone(),
            KeyScope::Titles(vec![0]),
            &[Spec::keydb(&pool, &calls)],
            AcquireOptions::default(),
            &FakeClock::default(),
        )
        .unwrap();
        assert_eq!(set.lazy(), &[(b, b + n)], "the damaged file is Lazy");
        src.heal();
        let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
        let got = read(&mut r, &fx, 1, 0, 10);
        if proves {
            assert_eq!(got.unwrap(), fx.plain(b, 10));
        } else {
            assert_eq!(code(got), E7022, "never K1 over K2's ciphertext");
        }
    }
}

/// LK8. KS-16 [PV] §3.3: "Kvu = AES-G(Km, IDv)"; KS-14. Two groups → two online requests,
/// each with ≥ 8 units and the scanned VID. A seeded resolve over an image with no VID
/// sends the seed's VID (coord 3).
#[test]
fn each_piece_request_has_eight_units_and_the_vid() {
    let fx = two_units();
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1]),
        &[Spec::online(&[K1, K2], &calls)],
    )
    .unwrap();
    let online = calls.of("online");
    assert_eq!(online.len(), 2);
    for c in &online {
        assert!(c.samples >= crate::keysource::MIN_SAMPLE_UNITS, "{c:?}");
        assert_eq!(c.vid, Some(VID));
    }
    assert_eq!(set.status().keyed, 2);

    let seed = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    )
    .unwrap();
    let mut image = two_units();
    image.disc.aacs.as_mut().unwrap().volume_id = [0u8; 16];
    let calls = Calls::default();
    let opts = AcquireOptions {
        seed: Some(&seed),
        ..Default::default()
    };
    let set = resolve_with(
        &image,
        &mut image.source(),
        KeyScope::Titles(vec![1]),
        &[Spec::online(&[K2], &calls)],
        opts,
        &FakeClock::default(),
    )
    .unwrap();
    assert_eq!(
        calls.of("online")[0].vid,
        Some(VID),
        "the seed's in-memory VID"
    );
    assert_eq!(set.status().keyed, 1);
}

/// LK9 (guard). KS-5 [BD] §3.10.2: CPI "shall be set to 00₂ if the data is not encrypted";
/// KS-24 corroborates. Every probe clear → Ok, 0 requests, also with `n_decl = 1`.
#[test]
fn all_clear_pieces_are_never_refused() {
    for declared in [2, 1] {
        let fx = fixture(
            &[stream(1, 10, None), stream(2, 10, None)],
            declared,
            &[&[0, 1]],
        );
        let calls = Calls::default();
        let set = resolve(
            &fx,
            KeyScope::WholeDisc,
            &[Spec::keydb(&[K1], &calls), Spec::online(&[K1], &calls)],
        )
        .unwrap();
        assert_eq!(set.source_requests(), 0);
        assert_eq!(calls.len(), 0);
        assert_eq!(set.status().clear, 2);
    }
}

/// LK10. KS-10: a piece too small to ask with borrows units from its own playlist, and is
/// Lazy (never Missing) when it cannot.
#[test]
fn small_piece_borrows_or_goes_lazy_never_missing() {
    let fx = fixture(
        &[
            stream(1, 10, Some(K1)),
            stream(2, 4, Some(K2)),
            stream(3, 5, Some(K2)),
            stream(4, 3, Some(K3)),
        ],
        3,
        &[&[0, 1, 2], &[3]],
    );
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1]),
        &[Spec::keydb(&[K1], &calls), Spec::online(&[K2, K3], &calls)],
    )
    .unwrap();
    assert_eq!(calls.of("online").len(), 1, "S and T ask once, together");
    assert_eq!(
        calls.of("online")[0].samples,
        crate::keysource::MIN_SAMPLE_UNITS,
        "exactly the minimum: no unit read beyond it"
    );
    let (u, n) = fx.file(3);
    assert_eq!(
        set.lazy(),
        &[(u, u + n)],
        "U cannot borrow: Lazy, not Missing"
    );
    assert_eq!(set.status().keyed, 3);
}

/// SG23 ⚑ — per spec; do not change without a spec citation — KS-10 [BD] §3.9.2: "All AV
/// stream files that are referred to by one Title are included in the same CPS Unit".
/// Borrowing stays inside one playlist: pieces of two titles never lend each other units.
#[test]
fn playlist_pieces_share_a_cps_unit_for_borrowing() {
    assert!(
        crate::spec::keys::KS_10_TITLE_ONE_CPS_UNIT
            .text
            .contains("same CPS Unit")
    );
    let fx = fixture(
        &[stream(1, 4, Some(K2)), stream(2, 5, Some(K2))],
        2,
        &[&[0], &[1]],
    );
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1]),
        &[Spec::online(&[K2], &calls)],
    );
    assert_eq!(calls.of("online").len(), 0, "no cross-playlist borrow");
    // Nothing held and every piece Lazy: today's keyless case (KU §2.7).
    assert_eq!(code(set), E7022);
}

/// KS-10 [BD] §3.9.2: a stream file sits in one CPS unit, so with several declared units one
/// readable unit of a piece names its key: the piece is keyed by it and reads.
#[test]
fn one_sampled_unit_keys_its_piece_on_a_multi_unit_disc() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b + 3, b + n); // only B's first unit reads
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1, K2], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    assert!(set.lazy().is_empty());
    assert_eq!(set.status().keyed, 2);
    src.heal();
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(read(&mut r, &fx, 1, 0, 10).unwrap(), fx.plain(b, 10));
}

/// LK22. A sample-independent source (a keydb) is asked once per resolve. An online source that
/// knows no key for the disc is asked with two files' units at most, not with every file's.
#[test]
fn sample_independent_source_asked_once() {
    let files: Vec<BdFile> = (1..=5).map(|i| stream(i, 10, Some(K2))).collect();
    let fx = fixture(&files, 5, &[&[0], &[1], &[2], &[3], &[4]]);
    let calls = Calls::default();
    let r = resolve(
        &fx,
        KeyScope::WholeDisc,
        &[Spec::keydb(&[], &calls), Spec::online(&[], &calls)],
    );
    assert_eq!(code(r), E7032);
    assert_eq!(calls.of("keydb").len(), 1);
    assert_eq!(calls.of("online").len(), 2);
}

/// LK23a (J13, J15). A source that gives no answer (transport class) for 20 s of simulated
/// time is retried at 0, 1, 3, 7, 15 and 23 s, then answers: one request, the key proven.
#[test]
fn transient_source_failure_retried_until_it_answers() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let clock = Arc::new(FakeClock::default());
    let calls = Calls::default();
    let mut online = Spec::online(&[K1], &calls);
    online.clock = Some(clock.clone());
    online.down_until = Some(Duration::from_secs(20));
    let set = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &[online],
        AcquireOptions::default(),
        clock.as_ref(),
    )
    .unwrap();
    let at: Vec<u64> = calls.of("online").iter().map(|c| c.at.as_secs()).collect();
    assert_eq!(at, [0, 1, 3, 7, 15, 23]);
    assert_eq!(set.source_requests(), 1);
    assert_eq!(set.status().keyed, 1);
}

/// LK23b (J13, J15; Stop T31). A source that never answers is given up once 60 s pass with
/// no answer (E7028), then the next source is asked. An answered failure (a 5xx) is never
/// retried. A Stop during a backoff wait → `Halted`, no further attempt (Stop KT11).
#[test]
fn transient_source_gives_up_after_60s_without_an_answer() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let run = |specs: &[Spec], clock: &FakeClock, halt: Option<&Halt>| {
        let idle = Halt::new();
        resolve_halted(
            &fx,
            &mut fx.source(),
            KeyScope::Titles(vec![0]),
            specs,
            AcquireOptions::default(),
            clock,
            halt.unwrap_or(&idle),
        )
    };
    let calls = Calls::default();
    let clock = Arc::new(FakeClock::default());
    let mut dead = Spec::online(&[K1], &calls);
    dead.clock = Some(clock.clone());
    dead.down_until = Some(Duration::MAX);
    let r = run(std::slice::from_ref(&dead), &clock, None);
    assert_eq!(code(r), E7028);
    let at: Vec<u64> = calls.of("online").iter().map(|c| c.at.as_secs()).collect();
    assert_eq!(at, [0, 1, 3, 7, 15, 23, 31, 39, 47, 55, 60]);

    let calls = Calls::default();
    let clock = Arc::new(FakeClock::default());
    let mut dead = Spec::online(&[K1], &calls);
    dead.clock = Some(clock.clone());
    dead.down_until = Some(Duration::MAX);
    let mut next = Spec::online(&[K1], &calls);
    next.who = "next";
    let set = run(&[dead, next], &clock, None).expect("the next source answers");
    assert_eq!(calls.of("next").len(), 1);
    assert_eq!(set.status().keyed, 1);

    let calls = Calls::default();
    let mut five_xx = Spec::online(&[K1], &calls);
    five_xx.fails = Some(|| Error::KeyServiceUnavailable);
    assert_eq!(code(run(&[five_xx], &FakeClock::default(), None)), E7028);
    assert_eq!(calls.len(), 1, "an answered failure is never asked twice");

    let calls = Calls::default();
    let halt = Halt::new();
    let clock = Arc::new(FakeClock {
        cancel_at: Some((Duration::from_secs(2), halt.clone())),
        ..Default::default()
    });
    let mut dead = Spec::online(&[K1], &calls);
    dead.clock = Some(clock.clone());
    dead.down_until = Some(Duration::MAX);
    let r = run(&[dead], &clock, Some(&halt));
    assert!(matches!(r, Err(Error::Halted)));
    assert_eq!(calls.len(), 2, "no attempt after the Stop");
}

/// LK16. `[HD]` §4.3: an HD DVD EVOBU names its Title Key by the CPI's `TITLE_KEY_PTR`, so
/// every key a source gives is held under its entry number, whatever the file declares, and
/// proven on decrypted packs; a key that opens no pack refuses (E7013).
#[test]
fn hddvd_title_keys_are_held_by_entry_and_proven_on_packs() {
    for (declared, held, ok) in [
        (1, vec![K1], true),
        (64, vec![WRONG, K1], true),
        (64, vec![WRONG], false),
    ] {
        let ptr = held.len() as u16;
        let files = [
            BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(ps_clip_keyed(60, ptr)),
            BdFile::new("BDMV/index.bdmv", 1, None),
        ];
        let uk_ro = unit_key_ro(AacsVersion::V10, &vec![[0xEE; 16]; declared], &[1]);
        let mut img = encrypted_bd_image(&files, &uk_ro);
        encrypt_ps(&mut img, 0, &K1);
        let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
        let fx = Fx { img, disc };
        let calls = Calls::default();
        let r = resolve(
            &fx,
            KeyScope::Titles(vec![0]),
            &[Spec::keydb(&held, &calls)],
        );
        if !ok {
            assert_eq!(
                code(r),
                E7013,
                "{declared} declared: a wrong key must not pass"
            );
            continue;
        }
        let set = r.unwrap_or_else(|e| panic!("{declared} declared: refused: {e}"));
        let s = set.status();
        assert_eq!((s.keyed, s.best_effort), (1, false), "{declared} declared");
        let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
        assert_eq!(
            read(&mut r, &fx, 0, 0, 20).unwrap(),
            fx.plain(fx.file(0).0, 20),
            "{declared} declared: decrypted"
        );
    }
}

/// A source numbers keys by position among the VTKF's present entries (`UnitKey::idx`); a
/// key is held under its entry's slot number, which is what `TITLE_KEY_PTR` names.
#[test]
fn hddvd_source_key_positions_map_to_vtkf_slots() {
    // A VTKF with entries 2 and 3 present (slot 1 empty).
    let mut vtkf = vec![0u8; 2480];
    vtkf[..12].copy_from_slice(crate::aacs::inf::VTKF_MAGIC);
    vtkf[0x80 + 0x24] = 0x80;
    vtkf[0x80 + 2 * 0x24] = 0x80;
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(ps_clip_keyed(60, 3)),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let mut img = encrypted_bd_image(&files, &vtkf);
    encrypt_ps(&mut img, 0, &K1);
    let disc = disc_over(&img, &vtkf, &[&[0]], DiscFormat::HdDvd);
    let fx = Fx { img, disc };
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[WRONG, K1], &calls)],
    )
    .expect("position 1 is entry 3");
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 20).unwrap(),
        fx.plain(fx.file(0).0, 20)
    );
}

/// A read that starts mid-EVOBU (no NV_PCK before its first encrypted pack) takes the CPI
/// from the nearest NV_PCK before it, and a read that continues the last one carries it.
#[test]
fn hddvd_read_mid_evobu_finds_the_cpi_before_it() {
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(ps_clip(60)),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let mut img = encrypted_bd_image(&files, &uk_ro);
    encrypt_ps(&mut img, 0, &K1);
    let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
    let fx = Fx { img, disc };
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    )
    .unwrap();
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    // Units 4..6 start at pack 12, two packs past the NV_PCK at pack 10; then 6..8 follows.
    assert_eq!(
        read(&mut r, &fx, 0, 4, 2).unwrap(),
        fx.plain(fx.unit(0, 4), 2)
    );
    assert_eq!(
        read(&mut r, &fx, 0, 6, 2).unwrap(),
        fx.plain(fx.unit(0, 6), 2)
    );
}

/// An HD DVD copy already in the clear (whole MPEG-PS packs, no scrambling flag) that kept its
/// AACS directory needs no key, however many keys its title-key file declares: the set is
/// clear, no source is asked, nothing is best effort.
#[test]
fn hddvd_in_the_clear_needs_no_key_whatever_it_declares() {
    let mut clip = vec![0u8; 30 * 2048];
    for (i, sector) in clip.chunks_mut(2048).enumerate() {
        for (j, b) in sector.iter_mut().enumerate() {
            *b = ((i * 31 + j) % 251) as u8 | 1;
        }
        sector[..4].copy_from_slice(&[0x00, 0x00, 0x01, 0xBA]);
        sector[20] &= !0x30;
    }
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 30, None).with_clip(clip),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    for declared in [1, 64] {
        let uk_ro = unit_key_ro(AacsVersion::V10, &vec![[0xEE; 16]; declared], &[1]);
        let img = encrypted_bd_image(&files, &uk_ro);
        let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
        let fx = Fx { img, disc };
        let calls = Calls::default();
        let set = resolve(&fx, KeyScope::Titles(vec![0]), &[Spec::keydb(&[], &calls)])
            .unwrap_or_else(|e| panic!("{declared} declared: a clear HD DVD refused: {e}"));
        let s = set.status();
        assert_eq!(
            (s.keyed, s.clear, s.best_effort),
            (0, 1, false),
            "{declared} declared"
        );
        assert_eq!(calls.len(), 0, "no source is asked for a clear disc");
        assert!(set.is_aacs(), "the set still answers for the AACS disc");
    }
}

// Drain a keyed image mux of `title` over `src`: the stream's end, or its error.
fn drain_keyed_image<S: SectorSource + Send + 'static>(
    src: S,
    title: DiscTitle,
    set: &KeyRing,
) -> std::io::Result<()> {
    use crate::pes::PesSource;
    let _serial = crate::sector::prefetched::holder_test_lock();
    let policy = crate::sector::read_stage::ReadPolicy::Image { batch: 30 };
    let ctx = crate::ctx::Ctx::default();
    let mut stream =
        crate::mux::resolve::build_keyed_pipeline(src, title, set, policy, &ctx).unwrap();
    loop {
        match stream.read() {
            Ok(Some(_)) => continue,
            Ok(None) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

/// An HD DVD `.EVO` need not end on the 3-sector unit grid: a clear title whose extent ends
/// one sector past a whole unit reads that tail and finishes, not E9030.
#[test]
fn hddvd_clear_title_reads_a_sub_unit_extent_tail() {
    let mut clip = vec![0u8; 33 * 2048];
    for sector in clip.chunks_mut(2048) {
        sector[..4].copy_from_slice(&[0x00, 0x00, 0x01, 0xBA]);
        sector[4..].fill(0x44);
    }
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 33, None).with_clip(clip),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]; 64], &[1]);
    let img = encrypted_bd_image(&files, &uk_ro);
    let mut disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
    let start = img.files[0].0;
    disc.titles[0].extents = vec![Extent {
        start_lba: start,
        sector_count: 31,
    }];
    let fx = Fx { img, disc };
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::Titles(vec![0]), &[Spec::keydb(&[], &calls)]).unwrap();
    let src = CountingSource::new(MemSource::new(fx.img.image.clone()));
    let log = src.log();
    drain_keyed_image(src, fx.disc.titles[0].clone(), &set)
        .unwrap_or_else(|e| panic!("a clear sub-unit tail refused: {e}"));
    assert!(
        log.touched(start + 30, start + 31),
        "the tail sector is read"
    );
    assert!(
        !log.touched(start + 31, start + 33),
        "nothing past the extent"
    );
}

/// A title may end inside a complete on-disc unit: decrypt the complete unit upstream,
/// then return only the selected bytes. Never pass the encrypted fragment to the mux.
#[test]
fn an_encrypted_sub_unit_selection_is_decrypted_and_clipped() {
    let mut fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    )
    .unwrap();
    fx.disc.titles[0].extents[0].sector_count = 29;
    let mut reader = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    let mut buf = vec![0xA5; 29 * 2048 + 16];
    assert_eq!(
        reader
            .read_sectors(fx.file(0).0, 29, &mut buf, true)
            .unwrap(),
        29 * 2048
    );
    assert_eq!(&buf[..29 * 2048], &fx.plain(fx.file(0).0, 10)[..29 * 2048]);
    assert_eq!(&buf[29 * 2048..], &[0xA5; 16]);
    drain_keyed_image(fx.source(), fx.disc.titles[0].clone(), &set)
        .expect("the mux reads the same clipped plaintext");
}

/// An HD DVD set's unit spans stay in LBA order across fragmented and interleaved pieces:
/// `span_at` bisects them.
#[test]
fn hddvd_set_spans_are_sorted_across_pieces() {
    use crate::keys::evidence::Piece;
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 30, Some(K1)),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let img = encrypted_bd_image(&files, &uk_ro);
    let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
    let fx = Fx { img, disc };
    let calls = Calls::default();
    let f = factory(&[Spec::keydb(&[K1], &calls)]);
    let ctx = crate::ctx::Ctx::new(Halt::new());
    let mut reader = fx.source();
    let mut ev =
        KeyEvidence::from_disc(&fx.disc, &mut reader, KeyScope::Titles(vec![0]), &ctx).unwrap();
    // Piece A is fragmented (descending extents); piece B sits between A's extents.
    ev.pieces = vec![
        Piece {
            spans: vec![(5000, 30, 5000), (1000, 30, 5030)],
            titles: vec![0],
            rank: 1,
        },
        Piece {
            spans: vec![(3000, 30, 3000)],
            titles: vec![0],
            rank: 1,
        },
    ];
    let set = super::resolve::acquire(
        &ev,
        &mut Sampler::new(&mut reader),
        &f,
        AcquireOptions::default(),
        &ctx,
        &FakeClock::default(),
    )
    .unwrap()
    .keys;
    let starts: Vec<u32> = set.0.spans.iter().map(|s| s.0).collect();
    assert_eq!(starts, [1000, 3000, 5000]);
}

/// LK17. A set is bound to its disc (hash, capacity, format, VID fingerprint), and its
/// `Debug` shows no key or VID bytes.
#[test]
fn key_set_bound_to_disc_and_debug_redacts_keys_and_vid() {
    let fx = two_units();
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1, K2], &calls)]).unwrap();
    assert!(set.is_for(&fx.disc.media_id()));
    let mut other = two_units();
    other.disc.aacs.as_mut().unwrap().disc_hash = "0xffff".into();
    assert!(!set.is_for(&other.disc.media_id()));
    let mut other = two_units();
    other.disc.aacs.as_mut().unwrap().volume_id = [1; 16];
    assert!(!set.is_for(&other.disc.media_id()));
    let mut other = two_units();
    other.disc.format = DiscFormat::Uhd;
    assert!(!set.is_for(&other.disc.media_id()));
    let mut other = two_units();
    other.disc.capacity_sectors += 3;
    assert!(!set.is_for(&other.disc.media_id()));
    caller_bug(|| set.title_reader(&other.disc, 0, fx.source()));
    assert!(set.vid_fingerprint().is_some());
    assert_eq!(set.proven_key_fingerprints().len(), 2);

    let dbg = format!("{set:?}").to_ascii_lowercase();
    for secret in [K1, K2, VID] {
        let hex: String = secret.iter().map(|b| format!("{b:02x}")).collect();
        assert!(!dbg.contains(&hex), "{dbg}");
        let dec: Vec<String> = secret.iter().map(|b| b.to_string()).collect();
        assert!(!dbg.contains(&dec.join(", ")), "{dbg}");
    }
}

/// LK18. A Stop during resolve builds no set.
#[test]
fn stop_during_resolve_builds_no_set() {
    let fx = two_units();
    let halt = Halt::new();
    let mut src = fx.source();
    // Stopped on the first read: before any source is asked.
    src.halt_after = Some((halt.clone(), Arc::new(Mutex::new(1))));
    let calls = Calls::default();
    let opts = AcquireOptions {
        ..Default::default()
    };
    let r = resolve_halted(
        &fx,
        &mut src,
        KeyScope::WholeDisc,
        &[Spec::keydb(&[K1, K2], &calls)],
        opts,
        &FakeClock::default(),
        &halt,
    );
    assert!(matches!(r, Err(Error::Halted)));
    assert_eq!(calls.len(), 0, "no source is asked after a Stop");

    let halt = Halt::new();
    let mut online = Spec::online(&[K1, K2], &calls);
    online.cancel = Some(halt.clone());
    let opts = AcquireOptions {
        ..Default::default()
    };
    let r = resolve_halted(
        &fx,
        &mut fx.source(),
        KeyScope::WholeDisc,
        &[online],
        opts,
        &FakeClock::default(),
        &halt,
    );
    assert!(matches!(r, Err(Error::Halted)));
}

// ── §2.4: proof on first read ───────────────────────────────────────────────

// File B (K2) Lazy: every probe of it faulted at resolve time. Pool K1 + K2.
fn lazy_b(pool: &[[u8; 16]]) -> (Fx, KeyRing, Faulty) {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::WholeDisc,
        &[Spec::keydb(pool, &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    src.heal();
    (fx, set, src)
}

/// LK15 (a)–(f). KS-1 [BD] §3.10.1: "encryption is applied to every Aligned Unit in the
/// file"; KS-2 (a unit is 3 sectors); KS-7 (Informative): "Each physical sector in an
/// Aligned Unit shall be allocated contiguously". A Lazy piece is proven on first read.
#[test]
fn on_arrival_proof() {
    // (a) a pool key and an in-batch partner → proven.
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let b = fx.file(1).0;
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 2, 4).unwrap(),
        fx.plain(fx.unit(1, 2), 4)
    );
    assert_eq!(set.proof_cache().get(b), Some(Proof::Proven(1)));

    // (b) no pool key opens it → E7022 (title) / blanked and counted (image); nothing asked.
    let (fx, set, src) = lazy_b(&[K1]);
    let mut r = set.title_reader(&fx.disc, 0, src.clone()).unwrap();
    assert_eq!(code(read(&mut r, &fx, 1, 0, 4)), E7022);
    let mut w = set.whole_disc_reader(&fx.disc, src, None).unwrap();
    let mut buf = vec![0u8; ALIGNED_UNIT_LEN];
    w.read_sectors(fx.unit(1, 0), 3, &mut buf, true)
        .expect("an image blanks the unit, never stops");
    assert!(buf.iter().all(|&b| b == 0));
    assert_eq!(w.blanked_units(), 1);

    // (c) the piece's LAST unit: no forward units; the backward side read finds a partner.
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let counted = CountingSource::new(src);
    let log = counted.log();
    let mut r = set.title_reader(&fx.disc, 0, counted).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 9, 1).unwrap(),
        fx.plain(fx.unit(1, 9), 1)
    );
    assert!(
        log.touched(fx.unit(1, 0), fx.unit(1, 9)),
        "a backward side read"
    );
    assert_eq!(set.proof_cache().get(fx.file(1).0), Some(Proof::Proven(1)));

    // (d) both side reads fault (dead neighbours) → provisional one-unit proof: decrypted,
    // `Ok(n)` for the whole request, never a read error.
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let (b, n) = fx.file(1);
    src.kill(b, fx.unit(1, 5));
    src.kill(fx.unit(1, 6), b + n);
    let mut r = set.title_reader(&fx.disc, 0, src.clone()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 5, 1).unwrap(),
        fx.plain(fx.unit(1, 5), 1)
    );
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Provisional(1, fx.unit(1, 5)))
    );
    // A re-read of the proving unit is not independent confirmation.
    let mut r2 = set.title_reader(&fx.disc, 0, src).unwrap();
    read(&mut r2, &fx, 1, 5, 1).unwrap();
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Provisional(1, fx.unit(1, 5)))
    );

    // (e) across 3 passes: a tail unit with permanently dead neighbours is decrypted every
    // pass; passes 2 and 3 reuse the ProofCache (shared by the set's clones): 0 side reads.
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let (b, n) = fx.file(1);
    src.kill(b, fx.unit(1, 9));
    for pass in 0..3 {
        let set = set.clone();
        let counted = CountingSource::new(src.clone());
        let log: ReadLog = counted.log();
        let mut r = set.title_reader(&fx.disc, 0, counted).unwrap();
        assert_eq!(
            read(&mut r, &fx, 1, 9, 1).unwrap(),
            fx.plain(fx.unit(1, 9), 1)
        );
        let side = log
            .reads()
            .iter()
            .filter(|&&(l, _)| l != fx.unit(1, 9))
            .count();
        assert_eq!(side, if pass == 0 { 1 } else { 0 }, "pass {pass}");
    }
    assert!(set.proof_cache().get(b).is_some() && n > 0);

    // (f) a provisional key contradicted by the piece's next readable unit → key conflict.
    let (mut fx, _, _) = lazy_b(&[K1, K2]);
    fx.reencrypt(1, 5, &K1);
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::WholeDisc,
        &[Spec::keydb(&[K1, K2], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    src.heal();
    src.kill(b, fx.unit(1, 5));
    src.kill(fx.unit(1, 6), b + n);
    let mut r = set.title_reader(&fx.disc, 0, src.clone()).unwrap();
    read(&mut r, &fx, 1, 5, 1).expect("provisional under K1");
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Provisional(0, fx.unit(1, 5)))
    );
    src.heal();
    assert_eq!(
        code(read(&mut r, &fx, 1, 7, 1)),
        E7022,
        "K1 does not open unit 7"
    );
}

// File B (K2) Lazy as in `lazy_b`, its image first damaged by `damage`.
fn lazy_b_damaged(pool: &[[u8; 16]], damage: impl Fn(&mut Fx)) -> (Fx, KeyRing, Faulty) {
    let mut fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    damage(&mut fx);
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::WholeDisc,
        &[Spec::keydb(pool, &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    src.heal();
    (fx, set, src)
}

// Unit `u` of file `i`: its first sector read back as garbage (seed damaged), or zero-filled.
fn damage_seed(fx: &mut Fx, i: usize, u: u32) {
    let at = fx.unit(i, u) as usize * 2048;
    crate::test_util::damage_unit_seed(&mut fx.img.image[at..at + ALIGNED_UNIT_LEN]);
}
fn zero_unit(fx: &mut Fx, i: usize, u: u32) {
    let at = fx.unit(i, u) as usize * 2048;
    fx.img.image[at..at + ALIGNED_UNIT_LEN].fill(0);
}

/// ⚑ per spec; do not change without a spec citation. KU §2.4 proves a key on READABLE units:
/// a zero unit (KS-5: CPI "00₂ if the data is not encrypted") or a damaged seed (KS-4: "The
/// first 16 bytes of each Aligned Unit is used as the seed") is a hole, never proof or disproof.
#[test]
fn on_arrival_read_damage_neither_proves_nor_refutes() {
    assert!(
        crate::spec::keys::KS_4_SEED
            .text
            .contains("used as the seed")
    );
    assert!(
        crate::spec::keys::KS_5_CPI
            .text
            .contains("00₂ if the data is not encrypted")
    );
    let edge = |fx: &mut Fx| {
        damage_seed(fx, 1, 0);
        zero_unit(fx, 1, 1);
    };
    let holes = vec![0u8; 2 * ALIGNED_UNIT_LEN];
    // (a) damage alone proves nothing and reads as holes; the first intact unit proves K2.
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], edge);
    let b = fx.file(1).0;
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(read(&mut r, &fx, 1, 0, 2).unwrap(), holes);
    assert_eq!(set.proof_cache().get(b), None, "a hole is not proof");
    assert_eq!(
        read(&mut r, &fx, 1, 2, 2).unwrap(),
        fx.plain(fx.unit(1, 2), 2)
    );
    assert_eq!(set.proof_cache().get(b), Some(Proof::Proven(1)));

    // (b) no held key opens B: the damage is still holes, the first intact unit stops E7022.
    let (fx, set, src) = lazy_b_damaged(&[K1], edge);
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 0, 2).unwrap(),
        holes,
        "a hole is not disproof"
    );
    assert_eq!(
        code(read(&mut r, &fx, 1, 2, 1)),
        E7022,
        "a wrong key still stops"
    );

    // (c) damaged neighbours are not partners: the one intact unit is a provisional proof.
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| {
        (0..10)
            .filter(|&u| u != 5)
            .for_each(|u| damage_seed(fx, 1, u));
    });
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 5, 1).unwrap(),
        fx.plain(fx.unit(1, 5), 1)
    );
    assert_eq!(
        set.proof_cache().get(fx.file(1).0),
        Some(Proof::Provisional(1, fx.unit(1, 5)))
    );
}

// Unit `u` of file `i`: a garbage head that keeps both the CPI flag and the TS sync at byte 4
// (~1 in 341 damaged heads), so the seed test cannot tell it from an intact unit.
fn garble_keeping_sync(fx: &mut Fx, i: usize, u: u32) {
    damage_seed(fx, i, u);
    let at = fx.unit(i, u) as usize * 2048;
    fx.img.image[at + 4] = 0x47;
}

/// KS-4 [BD] §3.10.1: "The first 16 bytes of each Aligned Unit is used as the seed". A unit
/// no held key opens while a held key opens its partners is damage: blanked and counted,
/// never E7022, whether it would prove the key (a) or confirm a provisional one (b). (c) A
/// wrong key opens no unit at all and still stops E7022. Partners come from the batch only.
#[test]
fn on_arrival_a_garbled_head_keeping_sync_is_blanked_never_e7022() {
    // (a) the unit that would prove the key.
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| garble_keeping_sync(fx, 1, 0));
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    let mut want = fx.plain(fx.unit(1, 0), 4);
    want[..ALIGNED_UNIT_LEN].fill(0);
    assert_eq!(read(&mut r, &fx, 1, 0, 4).expect("damage, not E7022"), want);
    assert_eq!(r.blanked_units(), 1);
    assert_eq!(set.proof_cache().get(fx.file(1).0), Some(Proof::Proven(1)));

    // (b) the unit that would confirm a provisional key (dead neighbours made it provisional).
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| garble_keeping_sync(fx, 1, 7));
    let (b, n) = fx.file(1);
    src.kill(b, fx.unit(1, 5));
    src.kill(fx.unit(1, 6), b + n);
    let mut r = set.title_reader(&fx.disc, 0, src.clone()).unwrap();
    read(&mut r, &fx, 1, 5, 1).expect("provisional under K2");
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Provisional(1, fx.unit(1, 5)))
    );
    src.heal();
    let mut want = fx.plain(fx.unit(1, 7), 3);
    want[..ALIGNED_UNIT_LEN].fill(0);
    let got = read(&mut r, &fx, 1, 7, 3).expect("damage does not contradict a key");
    assert_eq!(got, want);
    assert_eq!(r.blanked_units(), 1);
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Proven(1)),
        "unit 8 confirms"
    );

    // (c) no held key opens B: the garbled unit and its partners alike, so E7022.
    let (fx, set, src) = lazy_b_damaged(&[K1], |fx| garble_keeping_sync(fx, 1, 0));
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        code(read(&mut r, &fx, 1, 0, 4)),
        E7022,
        "a wrong key still stops"
    );
}

/// KU §2.4 step 1: a unit that opens, whose only partners in the read are damaged (garbled
/// heads that kept their sync), looks further in side reads before any verdict: never E7022.
#[test]
fn on_arrival_damaged_batch_partners_fall_back_to_side_reads() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| garble_keeping_sync(fx, 1, 1));
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    let got = read(&mut r, &fx, 1, 0, 2).expect("a side read finds an intact partner");
    assert_eq!(&got[..ALIGNED_UNIT_LEN], &fx.plain(fx.unit(1, 0), 1)[..]);
    assert_eq!(set.proof_cache().get(fx.file(1).0), Some(Proof::Proven(1)));
}

/// Option A (E7013): a unit that opens, whose only partners are damaged (a garbled head that
/// kept its sync) and whose side reads find none, is a provisional proof, never E7022.
#[test]
fn on_arrival_only_damaged_partners_is_provisional_never_e7022() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| garble_keeping_sync(fx, 1, 5));
    let (b, n) = fx.file(1);
    src.kill(b, fx.unit(1, 4));
    src.kill(fx.unit(1, 6), b + n);
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    let mut want = fx.plain(fx.unit(1, 4), 2);
    want[ALIGNED_UNIT_LEN..].fill(0);
    assert_eq!(read(&mut r, &fx, 1, 4, 2).expect("damage, not E7022"), want);
    assert_eq!(r.blanked_units(), 1);
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Provisional(1, fx.unit(1, 4)))
    );
}

/// Option A (E7013): a damaged unit read alone after a provisional proof, with no readable
/// partner to vouch, is blanked and counted, never E7022; a second one is a stop.
#[test]
fn on_arrival_lone_damage_after_a_provisional_proof_is_blanked() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| {
        garble_keeping_sync(fx, 1, 7);
        garble_keeping_sync(fx, 1, 8);
    });
    let (b, n) = fx.file(1);
    let isolate = |u: u32| {
        src.heal();
        src.kill(b, fx.unit(1, u));
        src.kill(fx.unit(1, u + 1), b + n);
    };
    isolate(5);
    let mut r = set.title_reader(&fx.disc, 0, src.clone()).unwrap();
    read(&mut r, &fx, 1, 5, 1).expect("provisional under K2");
    isolate(7);
    let got = read(&mut r, &fx, 1, 7, 1).expect("damage does not contradict a key");
    assert_eq!(got, vec![0u8; ALIGNED_UNIT_LEN]);
    assert_eq!(r.blanked_units(), 1);
    assert_eq!(
        set.proof_cache().get(b),
        Some(Proof::Provisional(1, fx.unit(1, 5)))
    );
    isolate(8);
    assert_eq!(
        code(read(&mut r, &fx, 1, 8, 1)),
        E7022,
        "two intact seeds no key opens"
    );
}

/// Option A (E7013): a garbled head that kept its CPI flag and sync inside a clear piece is
/// damage: blanked and counted, never E7032.
#[test]
fn on_arrival_a_garbled_head_in_a_clear_piece_is_blanked_never_e7032() {
    let fx = fixture(&[stream(1, 10, None), stream(2, 10, None)], 2, &[&[0, 1]]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let mut fx = fx;
    garble_keeping_sync(&mut fx, 0, 4);
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    for (u, n) in [(4, 1), (3, 3)] {
        let mut buf = vec![0u8; n as usize * ALIGNED_UNIT_LEN];
        w.read_sectors(fx.unit(0, u), (n * 3) as u16, &mut buf, true)
            .expect("damage, not E7032");
        let at = (4 - u) as usize * ALIGNED_UNIT_LEN;
        assert!(buf[at..at + ALIGNED_UNIT_LEN].iter().all(|&b| b == 0));
    }
    assert_eq!(w.blanked_units(), 2);
}

/// Option A (E7013): a clear piece never has partners, so every garbled flagged unit in it,
/// at any LBA, is damage: blanked and counted, never a second-strike E7032.
#[test]
fn on_arrival_garbled_heads_at_two_lbas_of_a_clear_piece_are_blanked() {
    let fx = fixture(&[stream(1, 10, None), stream(2, 10, None)], 2, &[&[0, 1]]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let mut fx = fx;
    garble_keeping_sync(&mut fx, 0, 2);
    garble_keeping_sync(&mut fx, 0, 7);
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    for u in [2, 7] {
        let mut buf = vec![0u8; ALIGNED_UNIT_LEN];
        w.read_sectors(fx.unit(0, u), 3, &mut buf, true)
            .expect("damage, not E7032");
        assert!(buf.iter().all(|&b| b == 0));
    }
    assert_eq!(w.blanked_units(), 2);
}

/// Sweep, patch and image→ISO read through the whole-disc reader, one call per block. A
/// cluster of damaged units (KS-4: "The first 16 bytes of each Aligned Unit is used as the
/// seed") is blanked and counted wherever it falls, never E7013: multipass must not error.
#[test]
fn whole_disc_reader_blanks_clustered_damage() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1, K2], &calls)]).unwrap();
    let mut fx = fx;
    (3..6).for_each(|u| damage_seed(&mut fx, 1, u));
    let holes = vec![0u8; 3 * ALIGNED_UNIT_LEN];
    let read = |w: &mut WholeDiscReader<Faulty>, u: u32, n: u32| {
        let mut buf = vec![0u8; n as usize * ALIGNED_UNIT_LEN];
        w.read_sectors(fx.unit(1, u), (n * 3) as u16, &mut buf, true)
            .map(|_| masked(&buf))
    };
    // The cluster read first, then after an intact block: blanked and counted both ways.
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    assert_eq!(read(&mut w, 3, 3).unwrap(), holes, "a cluster read first");
    assert_eq!(read(&mut w, 0, 3).unwrap(), fx.plain(fx.unit(1, 0), 3));
    assert_eq!(w.blanked_units(), 3);
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    assert_eq!(read(&mut w, 0, 3).unwrap(), fx.plain(fx.unit(1, 0), 3));
    assert_eq!(read(&mut w, 3, 3).unwrap(), holes, "a cluster read later");
    assert_eq!(read(&mut w, 6, 4).unwrap(), fx.plain(fx.unit(1, 6), 4));
    assert_eq!(w.blanked_units(), 3);
}

/// Extract (a decrypted folder) blanks a cluster of damaged units and reports their bytes as
/// unreadable, never E7013 or E7032. KS-4 [BD] §3.10.1: "The first 16 bytes of each Aligned
/// Unit is used as the seed" — no key opens a damaged one, so it is neither proof nor disproof.
#[test]
fn extract_tree_blanks_clustered_damage() {
    let (fx, set, mut src) =
        lazy_b_damaged(&[K1, K2], |fx| (3..6).for_each(|u| damage_seed(fx, 1, u)));
    let dest = tempfile::tempdir().unwrap();
    let opts = crate::disc::ExtractOptions {
        keys: Some(&set),
        ..Default::default()
    };
    let res = fx
        .disc
        .extract_tree(&mut src, dest.path(), &opts, &crate::ctx::Ctx::default())
        .unwrap();
    assert!(
        !res.halted && res.files.iter().all(|f| f.complete),
        "every file is written"
    );
    assert!(
        !res.complete,
        "a folder with blanked units is not reported clean"
    );
    assert_eq!(res.bytes_unreadable, 3 * ALIGNED_UNIT_LEN as u64);
    let got = std::fs::read(dest.path().join("BDMV/STREAM/00002.m2ts")).unwrap();
    let mut want = fx.plain(fx.file(1).0, 10);
    want[3 * ALIGNED_UNIT_LEN..6 * ALIGNED_UNIT_LEN].fill(0);
    assert_eq!(masked(&got), want);
}

/// SG25 ⚑ — per spec; do not change without a spec citation — KS-1 [BD] §3.10.1:
/// "encryption is applied to every Aligned Unit in the file"; KS-2. The final unit of a Lazy
/// piece is decrypted (proven backward), never a read error.
#[test]
fn last_unit_of_piece_is_decrypted_not_withheld() {
    assert!(
        crate::spec::keys::KS_1_ENCRYPT_EVERY_UNIT
            .text
            .contains("every Aligned Unit")
    );
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 9, 1).unwrap(),
        fx.plain(fx.unit(1, 9), 1)
    );
}

/// SG26 ⚑ — per spec; do not change without a spec citation — KS-1, KS-2 [BD] §3.10.1: "An
/// Aligned Unit consists of 32 MPEG source packets". Every other unit of the piece
/// unreadable → the readable one is decrypted on a provisional proof, never withheld.
#[test]
fn unit_next_to_dead_sectors_is_decrypted_not_withheld() {
    assert!(
        crate::spec::keys::KS_2_ALIGNED_UNIT
            .text
            .contains("32 MPEG source packets")
    );
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let (b, n) = fx.file(1);
    src.kill(b, fx.unit(1, 3));
    src.kill(fx.unit(1, 4), b + n);
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 3, 1).unwrap(),
        fx.plain(fx.unit(1, 3), 1)
    );
}

/// SG27 ⚑ (LK15 (h)) — layering; `prefetched.rs` "lba/count are advisory". A decrypting
/// reader over a non-random-access source is refused at construction (E7013).
#[test]
fn decrypting_reader_sits_below_the_prefetcher() {
    let (fx, set, _) = lazy_b(&[K1, K2]);
    let nose = || NoSeek(MemSource::new(fx.img.image.clone()));
    caller_bug(|| set.title_reader(&fx.disc, 0, nose()));
    caller_bug(|| set.whole_disc_reader(&fx.disc, nose(), None).map(|_| ()));
    assert!(fx.source().random_access());
    let boxed: Box<dyn SectorSource> = Box::new(nose());
    assert!(!boxed.random_access(), "Box<dyn> forwards random_access");
}

// §5 FMTS. A UHD FMTS disc: file 0 (A, K1) and the forensic clip (file 1, 60 units, base key K2)
// with an index-1 segment over units 0..16 and an index-2 segment over units 20..36. Our
// phase is Even (F1 / F2); odd segment units are the alternate variant (ALT).
fn fmts_fixture() -> Fx {
    fmts_fixture_keyed(Some(K1), 2)
}

// `fmts_fixture` with file 0 under `key` (`None`: clear), declaring `declared` CPS units.
fn fmts_fixture_keyed(key: Option<[u8; 16]>, declared: usize) -> Fx {
    let files = [
        stream(1, 10, key),
        BdFile::new("BDMV/STREAM/00002.fmts", 180, Some(K2)),
        BdFile::new("AACS/IndividualSegment.tbl", 1, None),
    ];
    let mut fx = fixture(&files, declared, &[&[0], &[1], &[0, 1]]);
    fx.disc.format = DiscFormat::Fmts;
    let segs = [(1u16, 0u32, 16u32), (2, 20, 36)];
    let tbl = segment_table(&segs);
    let at = fx.file(2).0 as usize * 2048;
    fx.img.image[at..at + tbl.len()].copy_from_slice(&tbl);
    for &(index, a, b) in &segs {
        let ours = if index == 1 { F1 } else { F2 };
        for u in a..b {
            fx.reencrypt(1, u, if (u - a) % 2 == 0 { &ours } else { &ALT });
        }
    }
    fx
}

// An `IndividualSegment.tbl` of `(index, first unit, end unit)` records.
fn segment_table(segs: &[(u16, u32, u32)]) -> Vec<u8> {
    let mut tbl = Vec::new();
    tbl.extend_from_slice(&0x0100_0000u32.to_be_bytes());
    tbl.extend_from_slice(&(segs.len() as u16).to_be_bytes());
    tbl.extend_from_slice(&16u16.to_be_bytes());
    for &(index, a, b) in segs {
        tbl.extend_from_slice(&0x0100_0000u32.to_be_bytes());
        tbl.extend_from_slice(&index.to_be_bytes());
        tbl.extend_from_slice(&1u16.to_be_bytes());
        tbl.extend_from_slice(&(a * 32).to_be_bytes());
        tbl.extend_from_slice(&(b * 32 - 1).to_be_bytes());
    }
    tbl
}

// The FMTS disc whose forensic units are only the first eight of the clip.
fn short_forensic_disc() -> Fx {
    let mut fx = fmts_fixture_keyed(None, 1);
    for u in (8..16).chain(20..36) {
        fx.reencrypt(1, u, &K2);
    }
    fx
}

// With the segment table of `fx` unread through `src`, title 2 still rips: the forensic units
// the unit key does not open are blanked and counted.
fn assert_a_hidden_table_blanks_forensic_units(fx: &Fx, src: &mut Faulty) {
    let calls = Calls::default();
    let set = resolve_with(
        fx,
        src,
        KeyScope::Titles(vec![2]),
        &[Spec::keydb(&[K2], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    let mut r = set.title_reader(&fx.disc, 2, fx.source()).unwrap();
    let got = read(&mut r, fx, 1, 0, 60).unwrap();
    let mut want = fx.plain(fx.file(1).0, 60);
    want[..8 * ALIGNED_UNIT_LEN].fill(0);
    assert!(
        got == want,
        "the forensic units come out blank, the rest plain"
    );
    assert_eq!(r.blanked_units(), 8);
}

#[test]
fn an_unreadable_segment_table_is_a_hidden_one() {
    let fx = short_forensic_disc();
    let mut src = fx.source();
    let table = fx.file(2).0;
    src.kill(table, table + 1);
    assert_a_hidden_table_blanks_forensic_units(&fx, &mut src);
}

#[test]
fn a_blank_segment_table_is_a_hidden_one() {
    let mut fx = short_forensic_disc();
    let at = fx.file(2).0 as usize * 2048;
    fx.img.image[at..at + 2048].fill(0);
    let mut src = fx.source();
    assert_a_hidden_table_blanks_forensic_units(&fx, &mut src);
}

// With the table unread, the first window of samples lies in forensic units that a forensic key
// opens: that key must not pass as the disc's unit key.
#[test]
fn forensic_samples_under_a_hidden_table_do_not_become_the_unit_key() {
    let mut fx = fmts_fixture_keyed(None, 1);
    for u in (0..6).chain(20..36) {
        fx.reencrypt(1, u, &K2);
    }
    let mut src = fx.source();
    let table = fx.file(2).0;
    src.kill(table, table + 1);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src,
        KeyScope::Titles(vec![2]),
        &[Spec::online(&[F1, K2], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    let mut r = set.title_reader(&fx.disc, 2, fx.source()).unwrap();
    let got = read(&mut r, &fx, 1, 0, 60).unwrap();
    let mut want = fx.plain(fx.file(1).0, 60);
    want[6 * ALIGNED_UNIT_LEN..16 * ALIGNED_UNIT_LEN].fill(0);
    assert!(
        got == want,
        "the forensic units come out blank, the rest plain"
    );
    assert_eq!(r.blanked_units(), 10);
}

// A service that wants one key to open all it is sent still keys the disc: with the table unread
// the samples of several windows can hold forensic units, so one window's are sent next.
#[test]
fn a_service_wanting_one_key_for_all_samples_is_asked_with_one_window() {
    let mut fx = fmts_fixture_keyed(None, 1);
    for u in 0..16 {
        fx.reencrypt(1, u, &K2);
    }
    let mut src = fx.source();
    let table = fx.file(2).0;
    src.kill(table, table + 1);
    let calls = Calls::default();
    let online = Spec {
        answer: Answer::OpensAll,
        ..Spec::online(&[K2], &calls)
    };
    let set = resolve_with(
        &fx,
        &mut src,
        KeyScope::Titles(vec![2]),
        &[online],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    let asked: Vec<usize> = calls.of("online").iter().map(|c| c.samples).collect();
    assert_eq!(asked[..2], [32, crate::keysource::MIN_SAMPLE_UNITS]);
    let mut r = set.title_reader(&fx.disc, 2, fx.source()).unwrap();
    let got = read(&mut r, &fx, 1, 0, 60).unwrap();
    let mut want = fx.plain(fx.file(1).0, 60);
    want[20 * ALIGNED_UNIT_LEN..36 * ALIGNED_UNIT_LEN].fill(0);
    assert!(got == want, "only the forensic units come out blank");
}

// The FMTS disc with a two-sector segment table: index 1 over units 0..16 in the first
// sector, the index-2 segment over units 20..36 in the second, records past the clip between.
fn two_sector_table_disc() -> Fx {
    let files = [
        stream(1, 10, None),
        BdFile::new("BDMV/STREAM/00002.fmts", 180, Some(K2)),
        BdFile::new("AACS/IndividualSegment.tbl", 2, None),
    ];
    let mut fx = fixture(&files, 1, &[&[0], &[1], &[0, 1]]);
    fx.disc.format = DiscFormat::Fmts;
    let mut segs = vec![(1u16, 0u32, 16u32)];
    segs.extend(std::iter::repeat_n((2, 1000, 1001), 127));
    segs.push((2, 20, 36));
    let tbl = segment_table(&segs);
    let at = fx.file(2).0 as usize * 2048;
    fx.img.image[at..at + tbl.len()].copy_from_slice(&tbl);
    for (a, b, key) in [(0, 16, F1), (20, 36, F2)] {
        for u in a..b {
            fx.reencrypt(1, u, if (u - a) % 2 == 0 { &key } else { &ALT });
        }
    }
    fx
}

#[test]
fn a_hole_in_the_segment_table_costs_only_the_segments_it_hides() {
    let mut fx = two_sector_table_disc();
    let calls = Calls::default();
    let specs = [fmts_online(&calls)];
    let sound = resolve(&fx, KeyScope::Titles(vec![2]), &specs).unwrap();
    let mut r = sound.title_reader(&fx.disc, 2, fx.source()).unwrap();
    let mut want = read(&mut r, &fx, 1, 0, 60).unwrap();
    want[20 * ALIGNED_UNIT_LEN..36 * ALIGNED_UNIT_LEN].fill(0);

    let at = (fx.file(2).0 as usize + 1) * 2048;
    fx.img.image[at..at + 2048].fill(0);
    for seed in [None, Some(&sound)] {
        let opts = AcquireOptions {
            seed,
            ..Default::default()
        };
        let set = resolve_with(
            &fx,
            &mut fx.source(),
            KeyScope::Titles(vec![2]),
            &specs,
            opts,
            &FakeClock::default(),
        )
        .unwrap();
        let mut r = set.title_reader(&fx.disc, 2, fx.source()).unwrap();
        let got = read(&mut r, &fx, 1, 0, 60).unwrap();
        assert!(got == want, "seeded: {}", seed.is_some());
        assert_eq!(r.blanked_units(), 16, "seeded: {}", seed.is_some());
    }
}

#[test]
fn a_cut_stream_folder_that_hides_the_forensic_clip_refuses_no_ordinary_title() {
    let mut files: Vec<BdFile> = std::iter::once(stream(1, 10, Some(K1)))
        .chain(
            (2..=80)
                .filter(|&n| n != 60)
                .map(|n| stream(n, 1, Some(K1))),
        )
        .collect();
    files.push(BdFile::new("BDMV/STREAM/00060.fmts", 1, Some(K2)));
    files.push(BdFile::new("AACS/IndividualSegment.tbl", 1, None));
    let mut fx = fixture(&files, 1, &[&[0]]);
    fx.disc.format = DiscFormat::Fmts;
    let tbl = segment_table(&[(1, 0, 1)]);
    let at = fx.file(files.len() - 1).0 as usize * 2048;
    fx.img.image[at..at + tbl.len()].copy_from_slice(&tbl);
    cut_folder(&mut fx, "/BDMV/STREAM");
    let fs = crate::udf::read_filesystem(&mut fx.source()).unwrap();
    let listed = &fs.find_dir("/BDMV/STREAM").unwrap().entries;
    assert!(!listed.iter().any(|e| e.name.ends_with(".fmts")));

    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls)];
    let set = resolve(&fx, KeyScope::Titles(vec![0]), &specs).unwrap();
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 10).unwrap(),
        fx.plain(fx.file(0).0, 10)
    );
}

/// Key evidence reads the filesystem as the scan does, batched with the metadata partition
/// prefetched: a few commands where the direct walk sent one per sector, and the same
/// pieces and forensic layout.
#[test]
fn evidence_reads_the_filesystem_in_batched_commands() {
    let fx = fmts_fixture();
    let ctx = crate::ctx::Ctx::new(Halt::new());
    let mut batched = CountingSource::new(fx.source());
    let log = batched.log();
    let ev = KeyEvidence::from_disc(&fx.disc, &mut batched, KeyScope::WholeDisc, &ctx).unwrap();

    // The direct walk the evidence used to make, on the raw source.
    let mut direct = CountingSource::new(fx.source());
    let direct_log = direct.log();
    let fs = crate::udf::read_filesystem(&mut direct).unwrap();
    let files = crate::whole_disc::content_files_in(&fs, &mut direct).unwrap();
    let layout = super::fmts::layout(&fs, &mut direct)
        .unwrap()
        .expect("FMTS");
    let all: Vec<usize> = (0..fx.disc.titles.len()).collect();

    assert_eq!(
        ev.pieces,
        super::evidence::pieces(&fx.disc, &files, &all, true, None).expect("pieces")
    );
    let fmts = ev.fmts.as_ref().expect("the forensic layout");
    assert_eq!(fmts.ranges, layout.ranges);
    assert_eq!(fmts.clip, layout.clip);
    assert!(
        direct_log.reads().iter().all(|&(_, n)| n == 1),
        "the direct walk reads a sector per command"
    );
    assert!(
        log.count() * 3 <= direct_log.count(),
        "{} commands for the evidence, the direct walk {}",
        log.count(),
        direct_log.count()
    );
}

/// KS-25, KS-26 (evidence): an FMTS segment unit carries a forensic key, not the unit key, so
/// the main title's samples skip the segments; the forensic clip's base units are sampled.
#[test]
fn main_samples_skip_forensic_segment_units() {
    let fx = fmts_fixture();
    let mut src = fx.source();
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let layout = super::fmts::layout(&fs, &mut src).unwrap().expect("FMTS");
    let segments: Vec<(u32, u32)> = layout.ranges.iter().map(|&(s, e, _)| (s, e)).collect();
    let (c, n) = fx.file(1);
    let main = super::evidence::MainTitle {
        extents: vec![Extent {
            start_lba: c,
            sector_count: n,
        }],
        format: ContentFormat::BdTs,
        starts: Vec::new(),
    };
    let mut sampler = Sampler::new(&mut src);
    let skipped = sampler
        .main_samples(Some(&main), 32, &segments, &Halt::new())
        .unwrap();
    assert!(skipped.len() >= crate::keysource::MIN_SAMPLE_UNITS);
    assert!(
        skipped.iter().all(|u| opens(u, &K2)),
        "every sample is a base unit of the clip"
    );
    let all = sampler
        .main_samples(Some(&main), 32, &[], &Halt::new())
        .unwrap();
    assert!(
        all.iter().any(|u| !opens(u, &K2)),
        "the clip's segments are sampled when not skipped"
    );
}

/// KS-14 [BD] §3.9.3 on an FMTS disc: one declared unit is trusted, no piece probed unit by
/// unit. The main title's samples (its ciphertext is the forensic clip's), none from a
/// forensic segment, ask the source once; its key keys the pieces and the forensic set keys
/// the segments: the clip reads, the alternate phase still ciphertext.
#[test]
fn fmts_one_declared_unit_is_keyed_from_the_main_titles_base_units() {
    let fx = fmts_fixture_keyed(None, 1);
    let calls = Calls::default();
    let mut src = CountingSource::new(fx.source());
    let log = src.log();
    let set = resolve_with(
        &fx,
        &mut src,
        KeyScope::Titles(vec![2]),
        &[fmts_online(&calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    // One-unit reads are the forensic anchor's and phase probes', all inside the segments.
    let segments = [
        (fx.unit(1, 0), fx.unit(1, 16)),
        (fx.unit(1, 20), fx.unit(1, 36)),
    ];
    assert!(
        log.reads()
            .iter()
            .filter(|r| r.1 == 3)
            .all(|&(lba, _)| segments.iter().any(|&(s, e)| (s..e).contains(&lba))),
        "a piece was probed unit by unit: {:?}",
        log.reads()
    );
    let unit_calls: Vec<Call> = calls
        .of("online")
        .into_iter()
        .filter(|c| !c.forensic)
        .collect();
    assert_eq!(unit_calls.len(), 1, "one unit-key request");
    assert!(unit_calls[0].samples >= crate::keysource::MIN_SAMPLE_UNITS);
    assert!(
        unit_calls[0].units.iter().all(|u| opens(u, &K2)),
        "no forensic segment unit is a unit-key sample"
    );
    assert_eq!(set.status().keyed, 2);
    assert_eq!(set.status().forensic, ForensicState::Resolved);
    let mut r = set.title_reader(&fx.disc, 2, fx.source()).unwrap();
    let got = read(&mut r, &fx, 1, 0, 60).unwrap();
    let plain = fx.plain(fx.file(1).0, 60);
    for u in 0..60usize {
        let range = u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN;
        let alternate = (u < 16 || (20..36).contains(&u)) && u % 2 == 1;
        assert_eq!(got[range.clone()] == plain[range], !alternate, "unit {u}");
    }
}

/// A present but unparseable segment table is a refusal, never "not FMTS" (which would rip
/// forensic units as base content).
#[test]
fn fmts_malformed_segment_table_is_refused() {
    let mut fx = fmts_fixture();
    let at = fx.file(2).0 as usize * 2048;
    // record_size (bytes 6..8) no longer matches the record length.
    fx.img.image[at + 6..at + 8].copy_from_slice(&15u16.to_be_bytes());
    let calls = Calls::default();
    let r = resolve(
        &fx,
        KeyScope::Titles(vec![2]),
        &[Spec::keydb(&[K1, K2], &calls)],
    );
    assert!(matches!(r, Err(Error::FmtsKeyMissing)), "{:?}", r.err());
}

fn fmts_online(calls: &Calls) -> Spec {
    let mut s = Spec::online(&[K2], calls);
    s.fmts = vec![F1, F2];
    s
}

// KS-26: the base-key request is separate from the forensic A/B anchor. Stop on
// A's success; an empty A answer must leave the source available for B.
#[test]
fn fmts_phase_a_success_stops_and_phase_a_miss_tries_b() {
    for held_phase in [0, 1] {
        let mut fx = fmts_fixture();
        if held_phase == 1 {
            for (a, b, key) in [(0, 16, F1), (20, 36, F2)] {
                for u in a..b {
                    fx.reencrypt(1, u, if u % 2 == 1 { &key } else { &ALT });
                }
            }
        }
        let calls = Calls::default();
        let mut source = fmts_online(&calls);
        source.keys = vec![K1, K2];
        source.match_fmts_phase = true;
        let set = resolve(&fx, KeyScope::Titles(vec![2]), &[source]).unwrap();
        assert_eq!(set.status().forensic, ForensicState::Resolved);
        let anchors = calls.of("online").iter().filter(|c| c.forensic).count();
        assert_eq!(anchors, held_phase + 1, "only ask B when A has no key");
        let before = calls.len();
        let mut reader = set.title_reader(&fx.disc, 2, fx.source()).unwrap();
        let got = read(&mut reader, &fx, 1, 0, 16).unwrap();
        let plain = fx.plain(fx.file(1).0, 16);
        for u in 0..16 {
            let range = u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN;
            if u % 2 == held_phase {
                assert_eq!(got[range.clone()], plain[range]);
            } else {
                assert_ne!(got[range.clone()], plain[range]);
            }
        }
        assert_eq!(calls.len(), before, "muxing never asks again");
    }
}

/// LK12. KS-25, KS-26 (evidence, no public FMTS spec): the forensic set is fetched once for
/// all titles and passes; the clip's base content keeps its own proven key (K-3), and the
/// alternate phase stays ciphertext.
#[test]
fn fmts_set_fetched_once_for_all_titles_and_passes() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1, 2]),
        &[Spec::keydb(&[K1], &calls), fmts_online(&calls)],
    )
    .unwrap();
    let anchors = calls.of("online").iter().filter(|c| c.forensic).count();
    assert_eq!(anchors, 1, "one anchor round");
    assert_eq!(set.status().forensic, ForensicState::Resolved);
    let before = calls.len();
    for title in [1, 2, 1] {
        let mut r = set.title_reader(&fx.disc, title, fx.source()).unwrap();
        let got = read(&mut r, &fx, 1, 0, 60).unwrap();
        let plain = fx.plain(fx.file(1).0, 60);
        for u in 0..60usize {
            let unit = &got[u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN];
            let want = &plain[u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN];
            let alternate = (u < 16 || (20..36).contains(&u)) && (u % 2 == 1);
            if alternate {
                assert_ne!(unit, want, "unit {u}: alternate phase stays ciphertext");
            } else {
                assert_eq!(unit, want, "unit {u}");
            }
        }
    }
    assert_eq!(calls.len(), before, "nothing asks after resolve");
}

/// LK13. KS-25, KS-26 (evidence): every index-1 anchor unreadable → forensic Pending; a
/// decrypting single-pass or disc→ISO reader refuses E7026 before any output.
#[test]
fn fmts_all_anchors_unreadable_is_pending() {
    let fx = fmts_fixture();
    let src = fx.source();
    src.kill(fx.unit(1, 0), fx.unit(1, 16));
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::WholeDisc,
        &[Spec::keydb(&[K1], &calls), fmts_online(&calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    assert!(set.forensic_pending());
    assert_eq!(code(set.title_reader(&fx.disc, 1, fx.source())), E7026);
    assert_eq!(
        code(
            set.whole_disc_reader(&fx.disc, fx.source(), None)
                .map(|_| ())
        ),
        E7026
    );
    assert_eq!(
        code(check_decryptable(
            &fx.disc,
            false,
            Some(&set),
            &KeyScope::WholeDisc
        )),
        E7026
    );
    assert!(matches!(
        decrypt_status(&fx.disc, Some(&set)),
        DecryptStatus::ForensicPending
    ));
    assert!(check_decryptable(&fx.disc, true, Some(&set), &KeyScope::WholeDisc).is_ok());
    // Title A never touches the forensic clip.
    assert!(set.title_reader(&fx.disc, 0, fx.source()).is_ok());
    let gate =
        |t: usize| check_decryptable(&fx.disc, false, Some(&set), &KeyScope::Titles(vec![t]));
    assert!(gate(0).is_ok(), "title 0 is outside the forensic clip");
    assert_eq!(code(gate(1)), E7026);
}

/// LK15 (i) (KU4-4). KS-25, KS-26 (evidence). Segment units are never part of the on-arrival
/// proof: a Lazy forensic clip whose first readable unit is an alternate-phase unit, and
/// index-key units while forensic keys are Pending, cause no stop and no key conflict.
#[test]
fn on_arrival_proof_skips_forensic_segment_units() {
    let base_dead = |fx: &Fx, src: &Faulty| {
        src.kill(fx.unit(1, 16), fx.unit(1, 20));
        src.kill(fx.unit(1, 36), fx.unit(1, 60));
    };
    let fx = fmts_fixture();
    let calls = Calls::default();
    for pending in [false, true] {
        let src = fx.source();
        base_dead(&fx, &src);
        if pending {
            src.kill(fx.unit(1, 0), fx.unit(1, 16));
        }
        let set = resolve_with(
            &fx,
            &mut src.clone(),
            KeyScope::WholeDisc,
            &[Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)],
            AcquireOptions::default(),
            &FakeClock::default(),
        )
        .unwrap();
        assert_eq!(set.forensic_pending(), pending);
        let (c, n) = fx.file(1);
        assert_eq!(set.lazy(), &[(c, c + n)]);
        src.heal();
        let ext = [(c, c + n)];
        let mut r = set
            .decrypting(
                src,
                Some(&ext),
                StopKind::Title {
                    disc_hash: HASH.into(),
                },
                true,
            )
            .unwrap();
        // Unit 1: alternate phase, first readable; units 0..24 include index-key units.
        let got = read(&mut r, &fx, 1, 1, 23).unwrap();
        let plain = fx.plain(fx.unit(1, 1), 23);
        let unit =
            |b: &[u8], u: usize| b[u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN].to_vec();
        // Base units 16..20 (buffer 15..19) are proven on arrival and decrypted.
        for u in 15..19 {
            assert_eq!(unit(&got, u), unit(&plain, u), "base unit {}", u + 1);
        }
        assert_eq!(set.proof_cache().get(c), Some(Proof::Proven(1)));
        // Unit 1 is the alternate phase: left as ciphertext, CPI kept.
        assert_eq!(unit(&got, 0), masked(&fx.raw(fx.unit(1, 1), 1)));
        assert!(fx.raw(fx.unit(1, 1), 1)[0] & 0xC0 != 0);
    }
}

// ── §3.1 surfaces: extract, input, mux, session ─────────────────────────────

/// Nothing usable remains: a whole-disc copy where no stream file opens under any held key
/// still refuses E7032 before any output.
#[test]
fn whole_disc_refuses_when_no_file_opens() {
    let fx = two_units();
    let calls = Calls::default();
    let r = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K3], &calls)]);
    assert_eq!(code(r), E7032);
}

/// LK11 (K-2). KS-1 [BD] §3.10.1: "encryption is applied to every Aligned Unit in the
/// file"; KS-10. A decrypted folder never keys a file with a key that does not open it:
/// `resolve(WholeDisc)` leaves it Lazy and its units are blanked and counted, never E7032.
#[test]
fn extract_tree_blanks_a_file_no_key_opens() {
    let fx = two_units();
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)])
        .expect("one keyed file keeps the copy usable");
    assert_eq!(set.status().keyed, 1);
    assert_eq!(set.lazy().len(), 1);

    let (fx, set, mut src) = lazy_b(&[K1]);
    let dest = tempfile::tempdir().unwrap();
    let opts = crate::disc::ExtractOptions {
        keys: Some(&set),
        ..Default::default()
    };
    let res = fx
        .disc
        .extract_tree(&mut src, dest.path(), &opts, &crate::ctx::Ctx::default())
        .unwrap();
    let got = std::fs::read(dest.path().join("BDMV/STREAM/00002.m2ts")).unwrap();
    assert!(got.iter().all(|&b| b == 0), "B is blanked, not ciphertext");
    assert!(!res.complete, "blanked units are not good bytes");

    let (fx, set, mut src) = lazy_b(&[K1, K2]);
    let dest = tempfile::tempdir().unwrap();
    let opts = crate::disc::ExtractOptions {
        keys: Some(&set),
        ..Default::default()
    };
    let res = fx
        .disc
        .extract_tree(&mut src, dest.path(), &opts, &crate::ctx::Ctx::default())
        .unwrap();
    assert!(res.complete);
    for (i, name) in [(0, "00001"), (1, "00002")] {
        let got = std::fs::read(dest.path().join(format!("BDMV/STREAM/{name}.m2ts"))).unwrap();
        assert_eq!(masked(&got), fx.plain(fx.file(i).0, 10), "{name}");
    }
}

/// LK7. `resolve` retains no source: after it, the factory's `Arc` count is 1, and it is
/// unchanged, with no call made, across readers, three passes with on-arrival proofs and a
/// mux.
#[test]
fn resolve_retains_no_source_and_nothing_asks_after() {
    let _serial = crate::sector::prefetched::holder_test_lock();
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b, b + n);
    let calls = Calls::default();
    let f = factory(&[Spec::keydb(&[K1, K2], &calls)]);
    let set = KeyRing::acquire_for_disc(
        &fx.disc,
        &mut src.clone(),
        KeyScope::WholeDisc,
        &f,
        AcquireOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .unwrap()
    .keys;
    assert_eq!(Arc::strong_count(&f), 1);
    let asked = calls.len();
    src.heal();
    for _ in 0..3 {
        let mut r = set.title_reader(&fx.disc, 0, src.clone()).unwrap();
        assert_eq!(read(&mut r, &fx, 1, 0, 10).unwrap(), fx.plain(b, 10));
        let mut w = set.whole_disc_reader(&fx.disc, src.clone(), None).unwrap();
        let mut buf = vec![0u8; 30 * 2048];
        w.read_sectors(b, 30, &mut buf, true).unwrap();
    }
    // The mux needs a stream to run at all; with none it returns E6009 before reading.
    let mut title = fx.disc.titles[0].clone();
    title
        .streams
        .push(crate::disc::Stream::Video(crate::disc::VideoStream {
            pid: 0x1011,
            codec: crate::disc::Codec::Mpeg2,
            resolution: crate::disc::Resolution::R1080p,
            frame_rate: crate::disc::FrameRate::F23_976,
            hdr: crate::disc::HdrFormat::Sdr,
            color_space: crate::disc::ColorSpace::Bt709,
            display_aspect: None,
            secondary: false,
            label: Default::default(),
            measured_cicp: None,
        }));
    let r = crate::mux::mux_with_keys(
        crate::mux::Source::from_reader(
            Box::new(src.clone()),
            crate::mux::ScannedTitle::new(title, ContentFormat::BdTs),
        ),
        Some(&set),
        "null://",
        &crate::mux::MuxOptions {
            batch_sectors: 30,
            ..Default::default()
        },
        &crate::ctx::Ctx::default(),
    );
    // The fixture TS carries no muxable frames, so a mux that read every unit through the
    // held keys ends E6008 (MkvInvalid); E6009 would mean it never read.
    let e = r.expect_err("no muxable frames");
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_INVALID)
    );
    assert_eq!(Arc::strong_count(&f), 1);
    assert_eq!(calls.len(), asked, "nothing asks after resolve");
}

// A scannable encrypted BD image: one playlist over one K1 clip of 10 units.
fn scannable_image() -> (EncryptedBdImage, Disc) {
    use crate::dirimage::tests::{minimal_clpi, one_item_mpls};
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let files = [
        BdFile::new("BDMV/index.bdmv", 1, None),
        BdFile::new("BDMV/PLAYLIST/00000.mpls", 1, None),
        BdFile::new("BDMV/CLIPINF/00000.clpi", 1, None),
        BdFile::new("BDMV/STREAM/00000.m2ts", 30, Some(K1)),
    ];
    let mut img = encrypted_bd_image(&files, &uk_ro);
    for (i, bytes) in [(1, one_item_mpls(b"00000")), (2, minimal_clpi(320))] {
        let at = img.files[i].0 as usize * 2048;
        img.image[at..at + bytes.len()].copy_from_slice(&bytes);
    }
    let mut src = MemSource::new(img.image.clone());
    let cap = src.capacity_sectors();
    let disc = Disc::scan_image(&mut src, cap, &crate::disc::ScanOptions::default()).unwrap();
    assert_eq!(disc.titles.len(), 1, "the fixture scans to one title");
    (img, disc)
}

/// `InputOptions::keys` (KU §3.1, §3.5): an `iso://` AACS source opens through the rip's set,
/// gated by `check_decryptable`; with no set it refuses E7022.
#[test]
fn iso_input_reads_through_the_key_set() {
    let _serial = crate::sector::prefetched::holder_test_lock();
    let (img, disc) = scannable_image();
    let calls = Calls::default();
    let f = factory(&[Spec::keydb(&[K1], &calls)]);
    let set = KeyRing::acquire_for_disc(
        &disc,
        &mut MemSource::new(img.image.clone()),
        KeyScope::Titles(vec![0]),
        &f,
        AcquireOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .unwrap()
    .keys;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("disc.iso");
    std::fs::write(&path, &img.image).unwrap();
    let url = format!("iso://{}", path.display());
    let keyless = crate::input(
        &url,
        &crate::InputOptions::default(),
        &crate::ctx::Ctx::default(),
    );
    assert_eq!(crate::error_code(&keyless.err().unwrap()), Some(E7022));
    let opts = crate::InputOptions {
        keys: Some(set),
        ..Default::default()
    };
    let stream =
        crate::input(&url, &opts, &crate::ctx::Ctx::default()).expect("the set keys the title");
    assert_eq!(stream.info().extents, disc.titles[0].extents);
}

/// `DiscSession::resolve_key_set` resolves through the session's staged reader and keeps
/// nothing: the set is the caller's.
#[test]
fn session_resolves_a_key_set_through_its_reader() {
    let fx = two_units();
    let calls = Calls::default();
    let f = factory(&[Spec::keydb(&[K1, K2], &calls)]);
    let mut session = crate::session::DiscSession::from_parts_for_test(
        Some(two_units().disc),
        Some(Box::new(fx.source())),
    );
    let r = session
        .acquire_keys(
            KeyScope::WholeDisc,
            &f,
            AcquireOptions::default(),
            &crate::ctx::Ctx::default(),
        )
        .unwrap();
    assert_eq!(r.keys.status().keyed, 2);
    assert_eq!(calls.len(), 1);
    assert_eq!(Arc::strong_count(&f), 1);
}

/// KU §2.5: a title scope — even every title (`-t all`) — covers only the files its titles
/// play. A file no title plays is a whole-disc concern (blanked there), never a title refusal.
#[test]
fn titles_scope_never_keys_a_file_no_title_plays() {
    let fx = fixture(
        &[
            stream(1, 10, Some(K1)),
            stream(2, 10, Some(K2)),
            stream(3, 10, Some(K3)),
        ],
        3,
        &[&[0], &[1]],
    );
    let calls = Calls::default();
    let keydb = [Spec::keydb(&[K1, K2], &calls)];
    let set = resolve(&fx, KeyScope::Titles(vec![0, 1]), &keydb).unwrap();
    assert_eq!(set.status().keyed, 2);
    // The file no title plays is a whole-disc concern: kept lazy there, blanked on read.
    let whole = resolve(&fx, KeyScope::WholeDisc, &keydb).expect("damage, not E7032");
    assert_eq!(whole.status().keyed, 2);
    assert_eq!(whole.lazy().len(), 1);
}

/// KS-25, KS-26 (evidence). A forensic segment whose index has no held key refuses (E7026):
/// it is never decrypted with the base key.
#[test]
fn fmts_segment_without_its_index_key_refuses() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let mut online = fmts_online(&calls);
    online.fmts = vec![F1];
    let r = resolve(
        &fx,
        KeyScope::WholeDisc,
        &[Spec::keydb(&[K1], &calls), online],
    );
    assert_eq!(code(r), E7026);
}

// Counts full-recovery (ECC) reads through to the source.
#[derive(Clone)]
struct RecoveryCount(Faulty, Arc<Mutex<u32>>);

impl SectorSource for RecoveryCount {
    fn capacity_sectors(&self) -> u32 {
        self.0.capacity_sectors()
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        if r {
            *self.1.lock().unwrap() += 1;
        }
        self.0.read_sectors(lba, count, buf, r)
    }
}

/// KU §2.4, §6 (review item 2): the on-arrival loud stop on the live inline reader is E7022
/// at once, in both skip modes: never shrunk and retried, never an ECC recovery read,
/// never zero-filled as a bad sector.
#[test]
fn live_stream_stops_on_an_unkeyed_piece_without_recovery() {
    use crate::pes::PesSource;
    for skip in [true, false] {
        let (fx, set, src) = lazy_b(&[K1]);
        let recovery = Arc::new(Mutex::new(0u32));
        let reader = RecoveryCount(src, recovery.clone());
        let _serial = crate::sector::prefetched::holder_test_lock();
        let policy = crate::sector::read_stage::ReadPolicy::Live {
            batch: 30,
            skip_errors: skip,
        };
        let mut stream = crate::mux::resolve::build_keyed_pipeline(
            reader,
            fx.disc.titles[0].clone(),
            &set,
            policy,
            &crate::ctx::Ctx::default(),
        )
        .unwrap();
        let got = loop {
            match stream.read() {
                Ok(Some(_)) => continue,
                other => break other,
            }
        };
        let err = got.expect_err("an unkeyed readable unit stops the mux");
        assert_eq!(crate::error_code(&err), Some(E7022), "skip={skip}: {err}");
        assert_eq!(
            *recovery.lock().unwrap(),
            0,
            "skip={skip}: no ECC recovery read"
        );
        assert_eq!(
            (stream.errors(), stream.lost_bytes()),
            (0, 0),
            "skip={skip}"
        );
    }
}

/// Review item 1 (guard): the status counts keyed pieces and proven keys from the pieces
/// themselves, so a whole-disc resolve over a disc with no scanned titles (FK9's fixture)
/// still reports its keyed stream file: (keyed, proven) = (1, 1).
#[test]
fn whole_disc_status_counts_keyed_files_without_titles() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let s = set.status();
    assert_eq!((s.keyed, s.proven, s.lazy), (1, 1, 0), "{s:?}");
}

/// KS-14 [BD] §3.9.3. One declared unit: the key that opens the main title is the disc's key,
/// so every piece is keyed by it and asked for once, whatever other keys a source returns.
#[test]
fn single_declared_unit_keys_every_piece_with_the_main_titles_key() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K1))],
        1,
        &[&[0, 1]],
    );
    let (b, _) = fx.file(1);
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K2, K1], &calls)],
    )
    .unwrap();
    assert_eq!((set.status().keyed, set.lazy()), (2, &[][..]));
    assert_eq!(calls.of("keydb").len(), 1);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(read(&mut r, &fx, 1, 0, 10).unwrap(), fx.plain(b, 10));
}

/// KU §2.4 (review item 5): the held keys are tried on U first. A readable unit no held key
/// opens, alone in its read, stops within the read once one side read each way (never retried)
/// finds only readable partners no held key opens (option A: a lone failure alone is damage).
#[test]
fn unopenable_unit_stops_after_one_side_read_each_way() {
    let (fx, set, src) = lazy_b(&[K1]);
    let counted = CountingSource::new(src);
    let log = counted.log();
    let mut r = set.title_reader(&fx.disc, 0, counted).unwrap();
    assert_eq!(code(read(&mut r, &fx, 1, 4, 1)), E7022);
    let reads = log.reads();
    assert_eq!(reads[0], (fx.unit(1, 4), 3), "the requested read first");
    assert_eq!(reads.len(), 3, "then one side read each way");
}

/// KS-14 [BD] §3.9.3: "Num_of_CPS_Unit field (16 bits) indicates the number of CPS Units on
/// the disc". The declaration is trusted: with one unit no piece is probed, so even a piece
/// the disc puts under another key is keyed with the main title's key, the source asked once.
#[test]
fn single_declared_unit_is_trusted_without_probing_each_piece() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 3, Some(K2))],
        1,
        &[&[0, 1]],
    );
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    )
    .unwrap();
    assert_eq!((set.status().keyed, set.lazy()), (2, &[][..]));
    assert_eq!(calls.of("keydb").len(), 1);
}

/// KU §3.1 (review r2 M3): a keyless set over a title whose extents overlap (one inside
/// another) still stops with E7022 at the first AACS unit past the inner extent, never a
/// DecryptFailed handled as bad media, in both skip modes.
#[test]
fn keyless_set_over_overlapping_extents_stops_e7022() {
    use crate::pes::PesSource;
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let a = fx.file(0).0;
    let mut title = fx.disc.titles[0].clone();
    title.extents = vec![
        Extent {
            start_lba: a,
            sector_count: 30,
        },
        Extent {
            start_lba: a + 3,
            sector_count: 6,
        },
    ];
    let set = KeyRing::keyless_for(&title, ContentFormat::BdTs);
    for skip in [false, true] {
        let recovery = Arc::new(Mutex::new(0u32));
        let _serial = crate::sector::prefetched::holder_test_lock();
        let policy = crate::sector::read_stage::ReadPolicy::Live {
            batch: 3,
            skip_errors: skip,
        };
        let mut stream = crate::mux::resolve::build_keyed_pipeline(
            RecoveryCount(fx.source(), recovery.clone()),
            title.clone(),
            &set,
            policy,
            &crate::ctx::Ctx::default(),
        )
        .unwrap();
        // Start past the inner extent: its first read is unit 4 of the outer one.
        let mut buf = vec![0u8; ALIGNED_UNIT_LEN];
        let mut r = set
            .decrypting(fx.source(), None, set.title_stop(), false)
            .unwrap();
        r.set_unit_base(a);
        let direct = r.read_sectors(a + 12, 3, &mut buf, false);
        assert_eq!(
            code(direct),
            E7022,
            "skip={skip}: the unit past the inner extent"
        );
        let got = loop {
            match stream.read() {
                Ok(Some(_)) => continue,
                other => break other,
            }
        };
        let err = got.expect_err("AACS content with no key stops the mux");
        assert_eq!(crate::error_code(&err), Some(E7022), "skip={skip}: {err}");
        assert_eq!(*recovery.lock().unwrap(), 0, "skip={skip}");
    }
}

/// KS-14 [BD] §3.9.3. A piece with no readable unit at resolve is keyed by the one declared
/// unit's key without being read, and reads under it once healed.
#[test]
fn single_declared_unit_keys_an_unreadable_piece_without_reading_it() {
    let fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 3, Some(K1))],
        1,
        &[&[0, 1]],
    );
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    assert_eq!((set.status().keyed, set.lazy()), (2, &[][..]));
    src.heal();
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(read(&mut r, &fx, 1, 0, 3).unwrap(), fx.plain(b, 3));
}

/// KS-1 [BD] §3.10.1: "encryption is applied to every Aligned Unit in the file" — each clip
/// file keeps its own unit grid. `keyless_for` merges only overlapping extents; adjacent
/// clips stay separate spans, each anchored at its own start.
#[test]
fn keyless_set_keeps_adjacent_clips_on_their_own_grids() {
    let mut title = DiscTitle::empty();
    title.extents = [(100, 31), (131, 30), (140, 6)]
        .iter()
        .map(|&(start_lba, sector_count)| Extent {
            start_lba,
            sector_count,
        })
        .collect();
    let set = KeyRing::keyless_for(&title, ContentFormat::BdTs);
    assert_eq!(set.0.spans, [(100, 31, 100), (131, 30, 131)]);
    let anchors: Vec<u64> = set.0.arrival.iter().map(|p| p.spans[0].2).collect();
    assert_eq!(anchors, [100, 131]);
}

/// Review r3: a keyless set for a Session carries the disc's identity, so it fits that disc
/// through `is_for` like any set (no bypass) and no other; a bare `keyless_for` (Iso/Live,
/// never checked against a disc) carries none.
#[test]
fn keyless_session_set_is_bound_to_its_disc() {
    let fx = two_units();
    let set = KeyRing::keyless_for_disc(&fx.disc, 0).expect("title 0");
    assert!(set.is_for(&fx.disc.media_id()));
    let mut other = two_units();
    other.disc.aacs.as_mut().unwrap().disc_hash = "0xffff".into();
    assert!(!set.is_for(&other.disc.media_id()));
    assert!(KeyRing::keyless_for_disc(&fx.disc, 9).is_none());
    let bare = KeyRing::keyless_for(&fx.disc.titles[0], ContentFormat::BdTs);
    assert!(!bare.is_for(&fx.disc.media_id()), "no identity, no bypass");
}

/// A capture whose AACS `disc_hash` is empty is identified by its title-key file: the keyless
/// set still fits that disc.
#[test]
fn keyless_session_set_fits_a_disc_without_a_captured_hash() {
    let mut fx = two_units();
    fx.disc.aacs.as_mut().unwrap().disc_hash = String::new();
    assert!(!fx.disc.aacs.as_ref().unwrap().uk_ro.is_empty());
    let set = KeyRing::keyless_for_disc(&fx.disc, 0).expect("title 0");
    assert!(set.is_for(&fx.disc.media_id()));
}

/// KS-14 [BD] §3.9.3: one declared unit keys every piece from the main title's samples: a
/// piece with one readable unit of ten, and a one-unit piece, are keyed alike, and the only
/// source is asked once.
#[test]
fn single_declared_unit_needs_no_probe_of_each_piece() {
    let fx = fixture(
        &[
            stream(1, 10, Some(K1)),
            stream(2, 10, Some(K1)),
            stream(3, 1, Some(K1)),
        ],
        1,
        &[&[0, 1, 2]],
    );
    let (b, n) = fx.file(1);
    let src = fx.source();
    src.kill(b + 3, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src.clone(),
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    assert!(set.lazy().is_empty());
    assert_eq!(set.status().keyed, 3);
    assert_eq!(calls.of("keydb").len(), 1);
    src.heal();
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(read(&mut r, &fx, 1, 0, 10).unwrap(), fx.plain(b, 10));
}

// ── J23: would the disc's VID help? ────────────────────────────────────────

// Resolve `Titles([1])` of `two_units` (K2 held by no source) with the disc's VID zeroed or
// not; returns the refusal and the `vid_would_help` flag.
fn vid_help(zero_vid: bool, specs: &[Spec]) -> (Result<KeyRing>, bool) {
    let mut fx = two_units();
    if zero_vid {
        fx.disc.aacs.as_mut().unwrap().volume_id = [0u8; 16];
    }
    let flag = std::sync::atomic::AtomicBool::new(false);
    let opts = AcquireOptions {
        vid_would_help: Some(&flag),
        ..Default::default()
    };
    let r = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![1]),
        specs,
        opts,
        &FakeClock::default(),
    );
    (r, flag.load(std::sync::atomic::Ordering::SeqCst))
}

/// J23 (amends J11): KS-16 "Kvu = AES-G(Km, IDv)". A VID helps only when a Km is obtainable
/// (a keydb reports "matched, Media Key, no VID": `KeyNode::NoVid`) or a configured source
/// consumes the VID (`uses_vid`). Neither → the flag stays clear.
#[test]
fn vid_would_help_only_with_a_km_path_or_a_vid_consuming_source() {
    let calls = Calls::default();
    let plain = Spec::keydb(&[K1], &calls);
    let km = Spec {
        no_vid: true,
        ..Spec::keydb(&[], &calls)
    };
    let online = Spec {
        uses_vid: true,
        ..Spec::online(&[K1], &calls)
    };
    let (r, help) = vid_help(true, std::slice::from_ref(&plain));
    assert_eq!(
        (code(r), help),
        (E7022, false),
        "no Km path, no VID consumer"
    );
    let (r, help) = vid_help(true, std::slice::from_ref(&km));
    assert_eq!((code(r), help), (E7022, true), "a Km path");
    let (r, help) = vid_help(true, &[plain, online.clone()]);
    assert_eq!(
        (code(r), help),
        (E7022, true),
        "an online source configured"
    );
    let (_, help) = vid_help(false, &[km, online]);
    assert!(!help, "the VID was in hand: it did not help");
}

/// J23: `resolve` keeps a source's `miss_path` in the trace instead of flattening a matched
/// miss to `NoDerivableKey`, so "matched disc > no VID" reaches the front end.
#[test]
fn a_matched_miss_keeps_its_reason_in_the_trace() {
    use crate::aacs::trace::KeyNode;
    let fx = two_units();
    let calls = Calls::default();
    let km_no_vid = Spec {
        no_vid: true,
        ..Spec::keydb(&[], &calls)
    };
    let f = factory(&[km_no_vid, Spec::keydb(&[K1], &calls)]);
    let opts = AcquireOptions::default();
    let r = KeyRing::acquire_for_disc(
        &fx.disc,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &f,
        opts,
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    assert_eq!(
        r.trace.keys[0].path,
        [KeyNode::MatchedDisc, KeyNode::NoVid],
        "{:?}",
        r.trace.keys
    );
    let outcome = r.trace.keys[0].outcome;
    assert_eq!(
        outcome,
        crate::aacs::trace::KeyOutcome::MissingVid,
        "not a bare no-key"
    );
}

/// J23: a keydb entry with partial stored unit keys plus a Km but no VID still reports the
/// Km path (`NoVid`), so the VID would help the unit keys it lacks.
#[test]
fn partial_stored_keys_with_a_km_still_say_the_vid_would_help() {
    let calls = Calls::default();
    let partial = Spec {
        no_vid: true,
        ..Spec::keydb(&[K1], &calls)
    };
    let (r, help) = vid_help(true, &[partial]);
    assert_eq!((code(r), help), (E7022, true));
}

/// Review B-1: an unreachable key service is never coded Missing. With the online source
/// down, the largest title's piece is asked first and records the failure; a smaller
/// title's piece earlier on the disc is then skipped (the source is dead). The refusal is
/// the source failure (E7028), never E7022, which the engine could turn into E7034.
#[test]
fn an_unreachable_service_is_never_coded_missing() {
    let mut fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 20, Some(K2))],
        2,
        &[&[0], &[1]],
    );
    fx.disc.aacs.as_mut().unwrap().volume_id = [0u8; 16];
    let calls = Calls::default();
    let mut down = Spec::online(&[K1, K2], &calls);
    down.fails = Some(|| Error::KeyServiceUnavailable);
    down.uses_vid = true;
    let r = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![0, 1]),
        &[down],
        AcquireOptions::default(),
        &FakeClock::default(),
    );
    assert_eq!(code(r), E7028);
    assert_eq!(
        calls.of("online").len(),
        1,
        "the dead source is not asked again"
    );
}

/// Review minor 1: a Stop during the backoff after a transport failure still leaves the
/// request in the trace (a request went out), so a caller counting requests sees it.
#[test]
fn a_stop_during_backoff_keeps_the_asked_step() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let calls = Calls::default();
    let halt = Halt::new();
    let clock = Arc::new(FakeClock {
        cancel_at: Some((Duration::from_secs(2), halt.clone())),
        ..Default::default()
    });
    let mut dead = Spec::online(&[K1], &calls);
    dead.clock = Some(clock.clone());
    dead.down_until = Some(Duration::MAX);
    let out = Mutex::new(crate::aacs::trace::ResolutionTrace::new());
    let opts = AcquireOptions {
        trace: Some(&out),
        ..Default::default()
    };
    let r = resolve_halted(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &[dead],
        opts,
        &*clock,
        &halt,
    );
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    let t = out.lock().unwrap().clone();
    assert_eq!(t.keys.len(), 1, "the request that went out: {t:?}");
    assert_eq!(t.keys[0].who, "online");
}

// ── KU-E1: the trace on Ok and Err; `is_aacs` ──────────────────────────────

/// The per-source walk ("keydb > matched disc > online > …") answers "why no key", so
/// `resolve` hands it back through `AcquireOptions::trace` on a refusal too.
#[test]
fn resolve_returns_the_trace_on_ok_and_on_err() {
    let fx = two_units();
    let calls = Calls::default();
    let out = Mutex::new(crate::aacs::trace::ResolutionTrace::new());
    let opts = AcquireOptions {
        trace: Some(&out),
        ..Default::default()
    };
    let r = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![1]),
        &[Spec::keydb(&[K1], &calls)],
        opts,
        &FakeClock::default(),
    );
    assert_eq!(code(r), E7022);
    let t = out.lock().unwrap().clone();
    assert_eq!(t.keys.len(), 1, "{t:?}");
    assert_eq!(t.keys[0].who, "keydb");

    let out = Mutex::new(crate::aacs::trace::ResolutionTrace::new());
    let opts = AcquireOptions {
        trace: Some(&out),
        ..Default::default()
    };
    let f = factory(&[Spec::keydb(&[K1], &calls)]);
    let ok = KeyRing::acquire_for_disc(
        &fx.disc,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &f,
        opts,
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    assert_eq!(*out.lock().unwrap(), ok.trace);
}

/// The trace is redacted by construction: source labels, node and outcome enums, booleans
/// and counts. No key, VID or MKB byte reaches it, in any rendering (KU §2.1 memory only).
#[test]
fn the_resolution_trace_holds_no_key_vid_or_mkb_bytes() {
    let mut fx = two_units();
    let mkb = vec![0x9Du8; 64];
    fx.disc.aacs.as_mut().unwrap().mkb = mkb.clone().into();
    let calls = Calls::default();
    let km_no_vid = Spec {
        no_vid: true,
        ..Spec::keydb(&[], &calls)
    };
    let f = factory(&[
        km_no_vid,
        Spec::keydb(&[K1, K2], &calls),
        Spec::online(&[K1, K2], &calls),
    ]);
    let r = KeyRing::acquire_for_disc(
        &fx.disc,
        &mut fx.source(),
        KeyScope::Titles(vec![0, 1]),
        &f,
        AcquireOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    let text = format!("{:?} {:#?}", r.trace, r.trace);
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    for secret in [&K1[..], &K2[..], &VID[..], &mkb[..8]] {
        assert!(!text.contains(&hex(secret)), "hex bytes in {text}");
        assert!(
            !text.contains(&format!("{secret:?}")[1..20]),
            "byte list in {text}"
        );
    }
}

/// `is_aacs`: whether a set keys AACS content. `none()` does not, so a caller can tell it
/// apart from a resolved set, which `covers` alone (no disc) cannot (KU-E1).
#[test]
fn is_aacs_tells_none_from_a_resolved_set() {
    let fx = two_units();
    assert!(!KeyRing::none().is_aacs());
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &Calls::default())],
    )
    .unwrap();
    assert!(set.is_aacs());
}

/// Review minor 1, the other wake-up: a retry wait that ends on a Stop without reporting it
/// (the halt is then seen at the next attempt's check) still leaves the request's step.
#[test]
fn a_stop_seen_before_the_retry_keeps_the_asked_step() {
    struct WakeOnStop(Halt);
    impl Clock for WakeOnStop {
        fn now(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&self, _d: Duration, _halt: &Halt) -> Result<()> {
            self.0.cancel();
            Ok(())
        }
    }
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let calls = Calls::default();
    let halt = Halt::new();
    let mut dead = Spec::online(&[K1], &calls);
    dead.down_until = Some(Duration::MAX);
    let out = Mutex::new(crate::aacs::trace::ResolutionTrace::new());
    let opts = AcquireOptions {
        trace: Some(&out),
        ..Default::default()
    };
    let clock = WakeOnStop(halt.clone());
    let r = resolve_halted(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &[dead],
        opts,
        &clock,
        &halt,
    );
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(
        out.lock().unwrap().keys.len(),
        1,
        "the request that went out"
    );
}

// ── KU-E1b: the run's first source failure ─────────────────────────────────

/// Review KU-E1b item 4: with two sample-dependent sources, A fails (dead) on piece 1 and B
/// keys it; piece 2 then skips A and B holds no key for it. The refusal is A's failure
/// (E7028), never E7022 (which the engine could turn into E7034).
#[test]
fn a_dead_sources_failure_outlives_its_piece() {
    let fx = two_units();
    let calls = Calls::default();
    let mut a = Spec::online(&[K1, K2], &calls);
    a.who = "a";
    a.fails = Some(|| Error::KeyServiceUnavailable);
    let mut b = Spec::online(&[K1], &calls);
    b.who = "b";
    let r = resolve(&fx, KeyScope::Titles(vec![0, 1]), &[a, b]);
    assert_eq!(code(r), E7028);
    assert_eq!(calls.of("a").len(), 1, "a is dead after its failure");
}

/// Item 4, the FMTS anchor: a source that failed on the base content and went dead is
/// skipped at the anchor; the anchor's "no key" is that failure (E7028), not E7026.
#[test]
fn a_dead_sources_failure_outlives_it_at_the_fmts_anchor() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let mut a = Spec::online(&[K2], &calls);
    a.who = "a";
    a.fails = Some(|| Error::KeyServiceUnavailable);
    let mut b = Spec::online(&[K2], &calls);
    b.who = "b";
    let r = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1, 2]),
        &[Spec::keydb(&[K1], &calls), a, b],
    );
    assert_eq!(code(r), E7028);
    assert_eq!(
        calls.of("a").len(),
        1,
        "a dead source is not asked at the anchor"
    );
}

/// Item 5: a source that itself returns `Halted` (ST-K1b wires the rip's Stop into the
/// query) still leaves the request's trace step.
#[test]
fn a_source_halted_mid_request_keeps_the_asked_step() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    let calls = Calls::default();
    let mut stopped = Spec::online(&[K1], &calls);
    stopped.fails = Some(|| Error::Halted);
    let out = Mutex::new(crate::aacs::trace::ResolutionTrace::new());
    let opts = AcquireOptions {
        trace: Some(&out),
        ..Default::default()
    };
    let r = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &[stopped],
        opts,
        &FakeClock::default(),
    );
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(
        out.lock().unwrap().keys.len(),
        1,
        "the request that went out"
    );
}

mod key_path_tests;
mod parity;
mod parity_live;
mod stop_tests;

/// LK21 (K-13), per spec — KS-5 [BD] §3.10.2: CPI "shall be set to 00₂ if the data is not
/// encrypted"; corroborated by KS-22 (libaacs clears it per source packet). A decrypted
/// image says so in every packet, so re-scanning it finds only clear pieces and asks nothing.
#[test]
fn decrypt_clears_cpi_on_every_source_packet() {
    use crate::spec::keys::{KS_5_CPI, KS_22_LIBAACS_VERIFY_TS};
    assert!(KS_5_CPI.text.contains("00₂ if the data is not encrypted"));
    assert!(KS_22_LIBAACS_VERIFY_TS.text.contains("buf[i] &= ~0xc0;"));
    let mut fx = two_units();
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1, K2], &calls)]).unwrap();
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("out.iso");
    let cap = fx.disc.capacity_sectors;
    crate::write_image(&mut w, &dest, cap, &crate::ctx::Ctx::default()).unwrap();
    let bytes = std::fs::read(&dest).unwrap();
    for i in 0..2 {
        let (start, n) = fx.file(i);
        for lba in (start..start + n).step_by(3) {
            let o = lba as usize * 2048;
            for p in (0..ALIGNED_UNIT_LEN).step_by(192) {
                assert_eq!(bytes[o + p] & 0xC0, 0, "LBA {lba}, packet byte {p}: CPI");
            }
        }
    }
    // Re-scan the decrypted image: every piece reads Clear, and no source is asked.
    fx.img.image = bytes;
    let calls = Calls::default();
    let specs = [
        Spec::keydb(&[K1, K2], &calls),
        Spec::online(&[K1, K2], &calls),
    ];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    assert_eq!((set.status().clear, set.status().lazy), (2, 0));
    assert_eq!((calls.len(), set.source_requests()), (0, 0), "requests");
}

/// K-8: `n_decl` is read through `parse_title_keys`, so an HD DVD title-key file counts
/// too. Per spec KS-14 ("Num_of_CPS_Unit … the number of CPS Units on the disc") for BD;
/// HD DVD has no public book, per evidence KS-27.
#[test]
fn declared_cps_units_reads_hd_dvd_title_keys_too() {
    use crate::spec::keys::{KS_14_UNIT_KEY_BLOCK, KS_27_HDDVD_EVIDENCE};
    assert!(
        KS_14_UNIT_KEY_BLOCK
            .text
            .contains("indicates the number of CPS Units")
    );
    assert_eq!(KS_27_HDDVD_EVIDENCE.kind, crate::spec::QuoteKind::Evidence);
    // A VTKF with one available Title Key Entry (AV_FLG set in slot 0).
    let mut vtkf = vec![0u8; 2480];
    vtkf[..12].copy_from_slice(crate::aacs::inf::VTKF_MAGIC);
    vtkf[0x80] = 0x80;
    let mut fx = two_units();
    fx.disc.format = DiscFormat::HdDvd;
    fx.disc.content_format = ContentFormat::MpegPs;
    fx.disc.aacs.as_mut().unwrap().uk_ro = vtkf.into();
    assert_eq!(fx.disc.declared_cps_units(), Some(1));
}

/// The whole-disc reader's E6003 (kept from the pre-KU-X2 reader, engine
/// `an_empty_stream_map_with_titles_fails_loud`): an AACS disc whose titles have content
/// but whose image has no stream folder names the missing folder before any output.
#[test]
fn whole_disc_reader_refuses_titles_without_a_stream_folder() {
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let files = [
        BdFile::new("BDMV/index.bdmv", 1, None),
        BdFile::new("BDMV/AUXDATA/00000.bin", 30, None),
    ];
    let img = encrypted_bd_image(&files, &uk_ro);
    let disc = disc_over(&img, &uk_ro, &[&[1]], DiscFormat::BluRay);
    let fx = Fx { img, disc };
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    match set.whole_disc_reader(&fx.disc, fx.source(), None) {
        Err(Error::UdfNotFound { path }) => assert_eq!(path, "/BDMV/STREAM"),
        other => panic!("expected E6003, got {:?}", other.err()),
    }
}

/// KU §2.1 (6) "Refuse first": a whole-disc sweep reads every unit, so a Lazy piece
/// holding a readable encrypted probe no held key opens is blanked and counted by the
/// reader (E7013 option A policy), never refused E7032.
#[test]
fn whole_disc_reader_blanks_a_lazy_piece_no_held_key_opens() {
    let mut fx = fixture(&[stream(1, 10, Some(K1)), stream(2, 10, None)], 2, &[&[0]]);
    let at = fx.unit(1, 0) as usize * 2048;
    // An intact unit: TS sync at byte 4 of each packet, so its seed is not damage (KS-4).
    fx.img.plain[at..at + ALIGNED_UNIT_LEN]
        .chunks_mut(192)
        .for_each(|p| p[4] = 0x47);
    fx.reencrypt(1, 0, &WRONG);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let (b, n) = fx.file(1);
    assert_eq!(
        set.lazy(),
        &[(b, b + n)],
        "one unopened unit: Lazy (step 9.2)"
    );
    let mut w = set
        .whole_disc_reader(&fx.disc, fx.source(), None)
        .expect("a piece no key opens is blanked, not refused");
    let mut buf = vec![0xAAu8; ALIGNED_UNIT_LEN];
    w.read_sectors(fx.unit(1, 0), 3, &mut buf, true).unwrap();
    assert!(buf.iter().all(|&b| b == 0));
    assert_eq!(w.blanked_units(), 1);
    // A title rip that never reads B is unaffected.
    assert!(set.title_reader(&fx.disc, 0, fx.source()).is_ok());
}

/// E7013 option A, like the blanking above: a probe whose seed is damaged (no TS sync,
/// KS-4 [BD] §3.10.1 "The first 16 bytes of each Aligned Unit is used as the seed") opens
/// under no key and is blanked on read, never a stop, so it refuses no sweep up front.
#[test]
fn whole_disc_reader_does_not_refuse_a_damaged_probe() {
    let mut fx = fixture(&[stream(1, 10, Some(K1)), stream(2, 10, None)], 2, &[&[0]]);
    let at = fx.unit(1, 0) as usize * 2048;
    // A damaged seed: no TS sync at byte 4.
    fx.img.plain[at..at + ALIGNED_UNIT_LEN]
        .chunks_mut(192)
        .for_each(|p| p[4] = 0);
    fx.reencrypt(1, 0, &WRONG);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let mut w = set
        .whole_disc_reader(&fx.disc, fx.source(), None)
        .expect("a damaged probe refuses no copy");
    let mut buf = vec![0xAAu8; ALIGNED_UNIT_LEN];
    w.read_sectors(fx.unit(1, 0), 3, &mut buf, true).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "the damaged unit is blanked");
    assert_eq!(w.blanked_units(), 1);
}

/// With cb76dcc's damage rule (KU §2.4): a unit no held key opens while a held key opens a
/// partner in its batch is blanked, not a stop. So a Lazy piece with a probe a held key
/// opens is left to the on-arrival proof, never refused up front.
#[test]
fn whole_disc_reader_leaves_a_piece_with_an_opened_probe_to_arrival() {
    let mut fx = fixture(&[stream(1, 10, Some(K1)), stream(2, 10, None)], 2, &[&[0]]);
    for (u, key) in [(0, WRONG), (1, K1)] {
        let at = fx.unit(1, u) as usize * 2048;
        fx.img.plain[at..at + ALIGNED_UNIT_LEN]
            .chunks_mut(192)
            .for_each(|p| p[4] = 0x47);
        fx.reencrypt(1, u, &key);
    }
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let (b, n) = fx.file(1);
    assert_eq!(
        set.lazy(),
        &[(b, b + n)],
        "one opened, one unopened probe: Lazy"
    );
    assert!(set.whole_disc_reader(&fx.disc, fx.source(), None).is_ok());
}

/// A file extent near u32::MAX (untrusted UDF) must not overflow the piece math.
#[test]
fn pieces_survive_extents_near_the_lba_limit() {
    let fx = two_units();
    let files = vec![vec![(u32::MAX - 4, 10)]];
    let spans = crate::keys::resolve::whole_disc_pieces(&fx.disc, &files);
    assert!(!spans.is_empty());
}

/// The push-closure path (a title extent no file covers) survives an extent near u32::MAX.
#[test]
fn uncovered_title_extent_near_the_lba_limit_survives() {
    let mut fx = two_units();
    fx.disc.titles[0].extents = vec![Extent {
        start_lba: u32::MAX - 4,
        sector_count: 10,
    }];
    let spans = crate::keys::resolve::whole_disc_pieces(&fx.disc, &[]);
    assert!(!spans.is_empty());
}

/// One source flooding the pool cannot starve a later source's real key.
#[test]
fn a_flooding_source_does_not_starve_a_later_source() {
    let fx = two_units();
    let junk: Vec<[u8; 16]> = (0..300u32)
        .map(|i| {
            let mut k = [0u8; 16];
            k[..4].copy_from_slice(&(i + 1).to_be_bytes());
            k
        })
        .collect();
    let calls = Calls::default();
    let mut later = Spec::keydb(&[K1, K2], &calls);
    later.who = "later";
    let r = resolve(
        &fx,
        KeyScope::WholeDisc,
        &[Spec::keydb(&junk, &calls), later],
    );
    assert!(r.is_ok(), "{:?}", r.err());
}

/// A key service cannot flood the pool: keys past the cap are ignored.
#[test]
fn key_pool_is_capped() {
    let fx = two_units();
    let mut keys = vec![K1, K2];
    keys.extend((0..300u32).map(|i| {
        let mut k = [0u8; 16];
        k[..4].copy_from_slice(&(i + 1).to_be_bytes());
        k
    }));
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&keys, &calls)]).unwrap();
    assert!(format!("{set:?}").contains("keys_len: 256"), "{set:?}");
}

/// A disc that declares more CPS units than the pool cap takes that many keys.
#[test]
fn a_disc_of_many_cps_units_takes_all_their_keys() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 300, &[&[0]]);
    let mut keys: Vec<[u8; 16]> = (0..299u32)
        .map(|i| {
            let mut k = [0u8; 16];
            k[..4].copy_from_slice(&(i + 1).to_be_bytes());
            k
        })
        .collect();
    keys.push(K1);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&keys, &calls)]).unwrap();
    assert_eq!(set.status().keyed, 1);
}

/// A gone source during probing is reported, not counted as a soft fault.
#[test]
fn probe_reports_a_terminated_source() {
    let fx = two_units();
    let mut src = fx.source();
    src.fatal = true;
    for i in 0..2 {
        let (b, n) = fx.file(i);
        src.kill(b, b + n);
    }
    let calls = Calls::default();
    let r = resolve_with(
        &fx,
        &mut src,
        KeyScope::WholeDisc,
        &[Spec::keydb(&[K1, K2], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    );
    assert!(matches!(r, Err(Error::SourceTerminated)), "{r:?}");
}

/// A drive whose reads of `dead` fail as Linux reports a dead bus: SG_IO's `ioctl` errno, and
/// no capacity stated. `from` is the shortest read that fails.
struct DeadBus {
    inner: MemSource,
    dead: (u32, u32),
    from: u16,
    capacity: u32,
    /// The drive only hangs on `dead`, and answers everywhere else.
    hangs: bool,
    /// Its bus died: nothing reads any more.
    gone: bool,
}

impl DeadBus {
    /// A drive that is gone at its first read of `dead`.
    fn drive(fx: &Fx, dead: (u32, u32)) -> Self {
        DeadBus {
            inner: MemSource::new(fx.img.image.clone()),
            dead,
            from: 1,
            capacity: 0,
            hangs: false,
            gone: false,
        }
    }
}

impl SectorSource for DeadBus {
    fn capacity_sectors(&self) -> u32 {
        self.capacity
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        let end = lba + u32::from(count);
        if self.gone || (count >= self.from && self.dead.0 < end && lba < self.dead.1) {
            // An image file's bad range is only that.
            self.gone = self.capacity == 0 && !self.hangs;
            return Err(Error::IoError {
                source: std::io::Error::from_raw_os_error(5),
            });
        }
        self.inner.read_sectors(lba, count, buf, r)
    }
}

/// A bus that dies while an HD DVD's units are sampled, or later in its key proof, ends the
/// acquisition with the drive's error; an image file's bad range stays unreadable units.
#[test]
fn a_dead_bus_ends_an_hddvd_acquisition_with_the_drive_error() {
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(ps_clip_keyed(60, 1)),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let mut img = encrypted_bd_image(&files, &uk_ro);
    encrypt_ps(&mut img, 0, &K1);
    let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
    let fx = Fx { img, disc };
    let (start, sectors) = fx.file(0);
    // From 4 sectors up only the proof's windows fail: every sampled unit still reads.
    for from in [1u16, 4] {
        for capacity in [0, fx.disc.capacity_sectors] {
            let mut src = DeadBus {
                from,
                capacity,
                ..DeadBus::drive(&fx, (start, start + sectors))
            };
            let calls = Calls::default();
            let r = resolve_with(
                &fx,
                &mut src,
                KeyScope::Titles(vec![0]),
                &[Spec::keydb(&[K1], &calls)],
                AcquireOptions::default(),
                &FakeClock::default(),
            );
            let drive_error = matches!(r, Err(Error::IoError { .. }));
            assert_eq!(
                drive_error,
                capacity == 0,
                "reads of {from}+ sectors fail, capacity {capacity}: {r:?}"
            );
        }
    }
}

// ── Pipeline 3a: evidence with no captured identity (KA9) ─────────────────

/// KA9: evidence whose disc hash was never captured is still looked up by its title-key
/// file: the source is sent SHA-1(`Unit_Key_RO.inf`), the hash a keydb keys entries by,
/// and the ring binds to that hash.
#[test]
fn evidence_without_a_hash_is_looked_up_by_its_title_key_file() {
    struct HashSpy(Arc<Mutex<Vec<String>>>);
    impl KeySource for HashSpy {
        fn get_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
            self.0.lock().unwrap().push(ctx.disc_hash().to_string());
            Ok(vec![UnitKey::new(1, K1), UnitKey::new(2, K2)])
        }
        fn answer_depends_on_samples(&self) -> bool {
            false
        }
    }
    let mut fx = two_units();
    let aacs = fx.disc.aacs.as_mut().unwrap();
    let want = crate::aacs::inf::disc_hash_hex(&crate::aacs::inf::disc_hash(&aacs.uk_ro));
    aacs.disc_hash = String::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let spy = seen.clone();
    let f: crate::session::KeySourceFactory =
        Arc::new(move || vec![Box::new(HashSpy(spy.clone())) as Box<dyn KeySource>]);
    let ring = KeyRing::acquire_for_disc(
        &fx.disc,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &f,
        AcquireOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .unwrap()
    .keys;
    assert_eq!(*seen.lock().unwrap(), std::slice::from_ref(&want));
    let media = MediaId {
        disc_hash: want,
        ..fx.disc.media_id()
    };
    assert!(ring.is_for(&media));
    assert_eq!(
        fx.disc.media_id().disc_hash,
        media.disc_hash,
        "the disc derives it too"
    );
    assert!(ring.is_for(&fx.disc.media_id()));
}

// ── One encryption decision, every AACS format ──────────────────────────────

#[derive(Clone, Copy, Debug)]
enum Media {
    Bd,
    Uhd,
    HdDvd,
}

const MEDIA: [Media; 3] = [Media::Bd, Media::Uhd, Media::HdDvd];

// Units in the one stream file of a `media_fx` disc.
const MEDIA_UNITS: u32 = 10;

// Whole MPEG-PS packs (pack start in every sector, no scrambling flag): an HD DVD feature in
// the clear.
fn ps_clip(sectors: usize) -> Vec<u8> {
    ps_clip_keyed(sectors, 1)
}

// An HD DVD clip of whole packs: an NV_PCK every 10 packs whose CPI names Title Key `ptr`,
// then audio and video packs (`aacs::hddvd` fixtures), all in the clear.
fn ps_clip_keyed(sectors: usize, ptr: u16) -> Vec<u8> {
    use crate::aacs::hddvd::tests::{audio_pack, cpi, nav_pack, video_pack};
    (0..sectors)
        .flat_map(|i| match i % 10 {
            0 => nav_pack(&cpi(ptr, i as u32 + 1)),
            n if n % 3 == 1 => audio_pack(i as u8 | 1),
            _ => video_pack(i as u8),
        })
        .collect()
}

// Encrypt file `f` (an HD DVD clip) per pack under Title Key `key` (`[HD]` §4.3.2), each pack
// under the CPI of the NV_PCK before it; the plain copy keeps the clear packs.
fn encrypt_ps(img: &mut EncryptedBdImage, f: usize, key: &[u8; 16]) {
    let (start, sectors) = img.files[f];
    encrypt_packs(img, start..start + sectors, key);
}

// `encrypt_ps` for a clip whose packs lie at `lbas`, in this order.
fn encrypt_packs(img: &mut EncryptedBdImage, lbas: impl IntoIterator<Item = u32>, key: &[u8; 16]) {
    use crate::aacs::hddvd::{PackKind, classify, encrypt_pack};
    let mut cpi = None;
    for lba in lbas {
        let at = lba as usize * 2048;
        let pack = &mut img.image[at..at + 2048];
        match classify(pack) {
            PackKind::Nav(c) => cpi = c,
            _ => encrypt_pack(pack, key, &cpi.expect("an NV_PCK leads the clip")),
        }
    }
}

// A one-title `media` disc whose one stream file holds `MEDIA_UNITS` units, in the clear or
// encrypted under `key`, with a title-key file declaring `declared` keys.
fn media_fx(media: Media, key: Option<[u8; 16]>, declared: usize) -> Fx {
    let version = match media {
        Media::Uhd => AacsVersion::V20,
        _ => AacsVersion::V10,
    };
    let uk_ro = unit_key_ro(version, &vec![[0xEE; 16]; declared], &[1]);
    let (img, format) = match media {
        Media::Bd | Media::Uhd => {
            let img = encrypted_bd_image(&[stream(0, MEDIA_UNITS, key)], &uk_ro);
            let format = match media {
                Media::Uhd => DiscFormat::Uhd,
                _ => DiscFormat::BluRay,
            };
            (img, format)
        }
        Media::HdDvd => {
            let files = [
                BdFile::new("HVDVD_TS/FEATURE.EVO", MEDIA_UNITS * 3, None)
                    .with_clip(ps_clip(MEDIA_UNITS as usize * 3)),
                BdFile::new("BDMV/index.bdmv", 1, None),
            ];
            let mut img = encrypted_bd_image(&files, &uk_ro);
            if let Some(k) = &key {
                encrypt_ps(&mut img, 0, k);
            }
            (img, DiscFormat::HdDvd)
        }
    };
    let mut disc = disc_over(&img, &uk_ro, &[&[0]], format);
    if let (Media::Uhd, Some(a)) = (media, disc.aacs.as_mut()) {
        a.version = 2;
    }
    Fx { img, disc }
}

/// Every AACS format (BD, UHD, HD DVD) in the clear proceeds with no key source asked,
/// whatever its title-key file declares, for a title rip and a whole-disc copy alike, and
/// reads back as it is.
#[test]
fn every_format_in_the_clear_asks_no_source_whatever_it_declares() {
    for media in MEDIA {
        for declared in [1, 3] {
            for scope in [KeyScope::Titles(vec![0]), KeyScope::WholeDisc] {
                let fx = media_fx(media, None, declared);
                let calls = Calls::default();
                let specs = [Spec::keydb(&[K1], &calls), Spec::online(&[K1], &calls)];
                let set = resolve(&fx, scope.clone(), &specs).unwrap_or_else(|e| {
                    panic!("{media:?} {declared} declared {scope:?}: clear content refused: {e}")
                });
                assert_eq!(calls.len(), 0, "{media:?} {scope:?}: a source was asked");
                let s = set.status();
                assert_eq!(
                    (s.keyed, s.lazy, s.best_effort),
                    (0, 0, false),
                    "{media:?} {scope:?}"
                );
                assert!(s.clear >= 1, "{media:?} {scope:?}");
                let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
                assert_eq!(
                    read(&mut r, &fx, 0, 0, MEDIA_UNITS).unwrap(),
                    fx.plain(fx.file(0).0, MEDIA_UNITS),
                    "{media:?} {scope:?}"
                );
            }
        }
    }
}

/// Every AACS format with encrypted content asks the configured sources and, when none has
/// the key, refuses before any output: E7022 for a title rip, E7032 for a whole-disc copy.
#[test]
fn every_format_encrypted_with_no_key_refuses_typed() {
    for media in MEDIA {
        for (scope, want) in [
            (KeyScope::Titles(vec![0]), E7022),
            (KeyScope::WholeDisc, E7032),
        ] {
            let fx = media_fx(media, Some(K1), 1);
            let calls = Calls::default();
            let r = resolve(&fx, scope.clone(), &[Spec::keydb(&[], &calls)]);
            assert_eq!(code(r), want, "{media:?} {scope:?}");
            assert_eq!(calls.len(), 1, "{media:?} {scope:?}: the source is asked");
        }
    }
}

/// Every AACS format with encrypted content and a source holding its key decrypts it.
#[test]
fn every_format_encrypted_with_a_key_decrypts() {
    for media in MEDIA {
        let fx = media_fx(media, Some(K1), 1);
        assert_ne!(
            fx.raw(fx.file(0).0, 1),
            fx.img.plain[fx.file(0).0 as usize * 2048..][..ALIGNED_UNIT_LEN],
            "{media:?}: the fixture is encrypted"
        );
        let calls = Calls::default();
        let set = resolve(
            &fx,
            KeyScope::Titles(vec![0]),
            &[Spec::keydb(&[K1], &calls)],
        )
        .unwrap_or_else(|e| panic!("{media:?}: refused with its key held: {e}"));
        assert_eq!(calls.len(), 1, "{media:?}");
        assert_eq!(set.status().keyed, 1, "{media:?}");
        let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
        assert_eq!(
            read(&mut r, &fx, 0, 0, MEDIA_UNITS).unwrap(),
            fx.plain(fx.file(0).0, MEDIA_UNITS),
            "{media:?}: decrypted"
        );
    }
}

/// An FMTS disc takes the same decision: base content and forensic segments in the clear ask
/// no source, forensic keys included; encrypted segments under clear base content are keyed.
#[test]
fn fmts_in_the_clear_asks_no_source_encrypted_segments_are_keyed() {
    let mut fx = fmts_fixture();
    for f in [0, 1] {
        let (start, n) = fx.file(f);
        let span = start as usize * 2048..(start + n) as usize * 2048;
        let clear = masked(&fx.img.plain[span.clone()]);
        fx.img.image[span.clone()].copy_from_slice(&clear);
        fx.img.plain[span].copy_from_slice(&clear);
    }
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1, 2]),
        &[Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)],
    )
    .unwrap();
    assert_eq!(calls.len(), 0, "no source, forensic included");
    assert_eq!(set.status().forensic, ForensicState::None);

    for (a, b, key) in [(0, 16, F1), (20, 36, F2)] {
        for u in a..b {
            fx.reencrypt(1, u, if (u - a) % 2 == 0 { &key } else { &ALT });
        }
    }
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1, 2]),
        &[Spec::keydb(&[], &calls), fmts_online(&calls)],
    )
    .unwrap();
    assert!(
        calls.of("online").iter().any(|c| c.forensic),
        "encrypted segments ask for the forensic set"
    );
    assert_eq!(set.status().forensic, ForensicState::Resolved);
}

// Navigation headers start with bytes that resemble AACS scramble flags. They are
// filesystem data, so an encrypted-disc folder copy must preserve them verbatim.
#[test]
fn extract_tree_preserves_navigation_larger_than_two_sectors() {
    for stream_key in [Some(K1), None] {
        let mut playlist = vec![0x31; 2 * ALIGNED_UNIT_LEN];
        playlist[..8].copy_from_slice(b"MPLS0300");
        let mut clipinfo = vec![0x32; ALIGNED_UNIT_LEN];
        clipinfo[..8].copy_from_slice(b"HDMV0300");
        let mut image = vec![0x25; 2 * ALIGNED_UNIT_LEN];
        image[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let mut jar = vec![0x26; ALIGNED_UNIT_LEN];
        jar[..4].copy_from_slice(b"PK\x03\x04");
        let fx = fixture(
            &[
                stream(1, 10, stream_key),
                BdFile::new("BDMV/JAR/assets/menu.png", 0, None).with_clip(image.clone()),
                BdFile::new("BDMV/JAR/00000.jar", 0, None).with_clip(jar.clone()),
                BdFile::new("BDMV/PLAYLIST/00000.mpls", 0, None).with_clip(playlist.clone()),
                BdFile::new("BDMV/CLIPINF/00001.clpi", 0, None).with_clip(clipinfo.clone()),
            ],
            1,
            &[&[0]],
        );
        let calls = Calls::default();
        let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
        let dest = tempfile::tempdir().unwrap();
        let result = fx
            .disc
            .extract_tree(
                &mut fx.source(),
                dest.path(),
                &crate::disc::ExtractOptions {
                    keys: Some(&set),
                    ..Default::default()
                },
                &crate::ctx::Ctx::default(),
            )
            .unwrap();
        assert_eq!(
            result.bytes_lost(),
            0,
            "clear navigation must not be zero-filled as undecryptable"
        );
        assert!(result.complete);
        assert_eq!(
            std::fs::read(dest.path().join("BDMV/JAR/assets/menu.png")).unwrap(),
            image
        );
        assert_eq!(
            std::fs::read(dest.path().join("BDMV/JAR/00000.jar")).unwrap(),
            jar
        );
        assert_eq!(
            std::fs::read(dest.path().join("BDMV/PLAYLIST/00000.mpls")).unwrap(),
            playlist
        );
        assert_eq!(
            std::fs::read(dest.path().join("BDMV/CLIPINF/00001.clpi")).unwrap(),
            clipinfo
        );
        assert_eq!(
            masked(&std::fs::read(dest.path().join("BDMV/STREAM/00001.m2ts")).unwrap()),
            fx.plain(fx.file(0).0, 10)
        );
    }
}

// Equivalent chains must produce identical file trees, including metadata. A clear
// intermediate ISO must not need another key lookup or change decryption decisions.
#[test]
fn direct_folder_matches_decrypted_iso_to_folder_and_raw_is_unchanged() {
    fn tree(root: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        fn visit(
            root: &std::path::Path,
            at: &std::path::Path,
            files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
        ) {
            for entry in std::fs::read_dir(at).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    visit(root, &path, files);
                } else {
                    files.insert(
                        path.strip_prefix(root).unwrap().to_path_buf(),
                        std::fs::read(path).unwrap(),
                    );
                }
            }
        }
        let mut files = std::collections::BTreeMap::new();
        visit(root, root, &mut files);
        files
    }
    let (img, disc) = scannable_image();
    let calls = Calls::default();
    let sources = factory(&[Spec::keydb(&[K1], &calls)]);
    let ctx = crate::ctx::Ctx::default();
    let set = KeyRing::acquire_for_disc(
        &disc,
        &mut MemSource::new(img.image.clone()),
        KeyScope::WholeDisc,
        &sources,
        AcquireOptions::default(),
        &ctx,
    )
    .unwrap()
    .keys;
    let dir = tempfile::tempdir().unwrap();
    let direct = dir.path().join("direct");
    let result = disc
        .extract_tree(
            &mut MemSource::new(img.image.clone()),
            &direct,
            &crate::disc::ExtractOptions {
                keys: Some(&set),
                ..Default::default()
            },
            &ctx,
        )
        .unwrap();
    assert!(result.complete);
    assert_eq!(result.bytes_lost(), 0);
    let iso = dir.path().join("clear.iso");
    let mut reader = set
        .whole_disc_reader(&disc, MemSource::new(img.image.clone()), None)
        .unwrap();
    crate::write_image(&mut reader, &iso, disc.capacity_sectors, &ctx).unwrap();
    let asked = calls.len();
    let (clear_disc, mut reader) =
        crate::session::scan_iso(&iso, crate::disc::ScanOptions::default()).unwrap();
    let clear = KeyRing::acquire_for_disc(
        &clear_disc,
        reader.as_mut(),
        KeyScope::WholeDisc,
        &sources,
        AcquireOptions::default(),
        &ctx,
    )
    .unwrap()
    .keys;
    assert_eq!(calls.len(), asked, "clear content must not fetch keys");
    let chained = dir.path().join("chained");
    let result = clear_disc
        .extract_tree(
            reader.as_mut(),
            &chained,
            &crate::disc::ExtractOptions {
                keys: Some(&clear),
                ..Default::default()
            },
            &ctx,
        )
        .unwrap();
    assert!(result.complete);
    assert_eq!(result.bytes_lost(), 0);
    assert_eq!(tree(&direct), tree(&chained));
    let raw = dir.path().join("raw.iso");
    let mut reader = crate::whole_disc::raw_whole_disc_reader(MemSource::new(img.image.clone()));
    crate::write_image(&mut reader, &raw, disc.capacity_sectors, &ctx).unwrap();
    assert_eq!(std::fs::read(raw).unwrap(), img.image);
}

/// KU §2.3 step 9.2 on a one-unit disc: read errors that leave the main title's sampling short
/// of `MIN_SAMPLE_UNITS` must not end the lookup at the keydb's miss. The probed path reads
/// unit by unit, finds enough ciphertext and asks the online source; the keydb is not re-asked.
#[test]
fn damaged_main_samples_still_reach_the_online_source_after_a_keydb_miss() {
    let fx = fixture(&[stream(1, 90, Some(K1))], 1, &[&[0]]);
    let mut src = fx.source();
    // The sampler's windows are units 10-24, 25-39, 40-54, 55-69, 70-84 and 85-89: one dead
    // unit in each of the first five leaves only the last window's five units.
    for u in [11, 26, 41, 56, 71] {
        let lba = fx.unit(0, u);
        src.kill(lba, lba + 3);
    }
    let (start, sectors) = fx.file(0);
    let extent = Extent {
        start_lba: start,
        sector_count: sectors,
    };
    let min = crate::keysource::MIN_SAMPLE_UNITS;
    let sampled = crate::keysource::encrypted_units_until(
        &mut src,
        &[&[extent]],
        ContentFormat::BdTs,
        min,
        &[],
        None,
        &|u| crate::keys::evidence::holds_ciphertext(u, ContentFormat::BdTs),
    );
    assert!(
        (1..min).contains(&sampled.len()),
        "the fixture must leave too few samples, got {}",
        sampled.len()
    );

    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[], &calls), Spec::online(&[K1], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .expect("the online source holds the key");
    assert_eq!(calls.of("keydb").len(), 1, "the keydb is asked once");
    let online = calls.of("online");
    assert_eq!(online.len(), 1, "the online source is asked");
    assert!(online[0].samples >= min);
    assert_eq!(set.status().keyed, 1);
}

// What a keydb can come back with short of a key that opens the disc.
fn keydb_dead_ends(calls: &Calls) -> [(&'static str, Spec); 4] {
    [
        ("no entry", Spec::keydb(&[], calls)),
        ("a key that opens nothing", Spec::keydb(&[WRONG], calls)),
        (
            "an entry that needs a VID",
            Spec {
                no_vid: true,
                ..Spec::keydb(&[], calls)
            },
        ),
        (
            "an unreadable file",
            Spec {
                fails: Some(|| Error::KeydbLoad { path: "k".into() }),
                ..Spec::keydb(&[], calls)
            },
        ),
    ]
}

/// "Local keydb, then online": whatever the keydb comes back with short of a key that opens
/// the disc, the online source is asked next and its key is used, on every AACS layout.
#[test]
fn every_keydb_dead_end_fails_over_to_the_online_source() {
    let hddvd = {
        let files = [
            BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(ps_clip_keyed(60, 1)),
            BdFile::new("BDMV/index.bdmv", 1, None),
        ];
        let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
        let mut img = encrypted_bd_image(&files, &uk_ro);
        encrypt_ps(&mut img, 0, &K1);
        let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
        Fx { img, disc }
    };
    for (layout, fx) in [
        (
            "one CPS unit",
            fixture(&[stream(1, 90, Some(K1))], 1, &[&[0]]),
        ),
        (
            "two CPS units",
            fixture(&[stream(1, 90, Some(K1))], 2, &[&[0]]),
        ),
        ("HD DVD", hddvd),
    ] {
        for scope in [KeyScope::Titles(vec![0]), KeyScope::WholeDisc] {
            let calls = Calls::default();
            for (case, keydb) in keydb_dead_ends(&calls) {
                let at = format!("{layout}, {scope:?}, keydb: {case}");
                calls.0.lock().unwrap().clear();
                let online = Spec {
                    answer: Answer::All,
                    ..Spec::online(&[K1], &calls)
                };
                let set = resolve(&fx, scope.clone(), &[keydb, online])
                    .unwrap_or_else(|e| panic!("{at}: refused with {e}"));
                assert_eq!(calls.of("keydb").len(), 1, "{at}");
                assert_eq!(calls.of("online").len(), 1, "{at}");
                assert!(set.status().keyed >= 1, "{at}");
            }
        }
    }
}

/// A keydb key that opens the disc ends the lookup: the service is not asked.
#[test]
fn a_keydb_hit_never_asks_the_online_source() {
    let calls = Calls::default();
    let fx = fixture(&[stream(1, 90, Some(K1))], 1, &[&[0]]);
    let specs = [Spec::keydb(&[K1], &calls), Spec::online(&[K1], &calls)];
    resolve(&fx, KeyScope::Titles(vec![0]), &specs).unwrap();
    assert!(calls.of("online").is_empty());
}

/// When the online source is asked after the keydb and fails, its failure is reported: not
/// "no key" after a miss, nor "wrong key" (E7013) after a keydb key that opens nothing.
#[test]
fn a_failed_online_fallback_is_what_the_refusal_names() {
    let fx = fixture(&[stream(1, 90, Some(K1))], 1, &[&[0]]);
    for held in [Vec::new(), vec![WRONG]] {
        let calls = Calls::default();
        let online = Spec {
            fails: Some(|| Error::KeyServiceTokenInvalid),
            ..Spec::online(&[K1], &calls)
        };
        let specs = [Spec::keydb(&held, &calls), online];
        assert_eq!(
            code(resolve(&fx, KeyScope::Titles(vec![0]), &specs)),
            crate::error::E_KEY_SERVICE_TOKEN_INVALID,
            "{} keydb keys",
            held.len()
        );
        assert_eq!(calls.of("online").len(), 1);
    }
}

/// An image whose HD DVD proof windows are all unreadable has no pack to hold a key against:
/// the key given is applied best effort, not refused.
#[test]
fn an_hddvd_image_with_unreadable_proof_windows_applies_its_key_best_effort() {
    let fx = media_fx(Media::HdDvd, Some(K1), 1);
    let (start, sectors) = fx.file(0);
    // From 4 sectors up only the proof's windows fail: every sampled unit still reads.
    let mut src = DeadBus {
        from: 4,
        capacity: fx.disc.capacity_sectors,
        ..DeadBus::drive(&fx, (start, start + sectors))
    };
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .expect("the key is held");
    assert!(set.status().best_effort);
    assert_eq!(set.0.pool, [K1]);
}

// An HD DVD disc over one feature of `packs`, `title_keys` of them declared, with the sectors
// of each `(from, to, key)` range of the feature encrypted under `key`.
fn hddvd_fx(packs: Vec<u8>, title_keys: usize, ranges: &[(u32, u32, [u8; 16])]) -> Fx {
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(packs),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &vec![[0xEE; 16]; title_keys], &[1]);
    let mut img = encrypted_bd_image(&files, &uk_ro);
    let start = img.files[0].0;
    for (from, to, key) in ranges {
        encrypt_packs(&mut img, start + from..start + to, key);
    }
    let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
    Fx { img, disc }
}

/// In a set that opens the disc, one odd pack does not make a key wrong: a Title Key whose
/// only checkable pack is damaged is still held.
#[test]
fn a_title_key_whose_one_checkable_pack_is_damaged_is_kept() {
    use crate::aacs::hddvd::tests::{audio_pack, cpi, nav_pack, video_pack};
    // Title Key 2 names sectors 10..30: video, and one audio pack at 11. The proof windows
    // start at 10, 30 and 50, so only the first reads that pack.
    let packs: Vec<u8> = (0..60usize)
        .flat_map(|i| match i {
            0 | 30 => nav_pack(&cpi(1, i as u32 + 1)),
            10 => nav_pack(&cpi(2, i as u32 + 1)),
            11 => audio_pack(i as u8 | 1),
            12..30 => video_pack(i as u8),
            _ if i % 3 == 1 => audio_pack(i as u8 | 1),
            _ => video_pack(i as u8),
        })
        .collect();
    let mut fx = hddvd_fx(packs, 2, &[(0, 10, K1), (10, 30, K2), (30, 60, K1)]);
    let at = (fx.file(0).0 as usize + 11) * 2048;
    fx.img.image[at + 1800] ^= 1;
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1, K2], &calls)],
    )
    .expect("one damaged pack does not refuse the disc");
    assert_eq!(set.0.key_nums, [1, 2]);
    assert!(!set.status().best_effort);
}

/// A resolve seeded with an HD DVD's ring holds the seed's keys under their entry numbers and
/// asks no source again.
#[test]
fn a_seeded_hddvd_resolve_reuses_the_seeds_numbered_keys() {
    let fx = hddvd_fx(ps_clip_keyed(60, 2), 64, &[(0, 60, K1)]);
    let calls = Calls::default();
    let seed = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[WRONG, K1], &calls)],
    )
    .unwrap();
    let calls = Calls::default();
    let opts = AcquireOptions {
        seed: Some(&seed),
        ..Default::default()
    };
    let set = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[], &calls)],
        opts,
        &FakeClock::default(),
    )
    .expect("the seed holds the key");
    assert!(calls.of("keydb").is_empty(), "no source is asked again");
    assert_eq!(set.0.key_nums, seed.0.key_nums);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 20).unwrap(),
        fx.plain(fx.file(0).0, 20)
    );
}

/// A forensic table with no addressable segment has nothing to disagree with clear content.
#[test]
fn fmts_clear_content_with_only_stale_segments_needs_no_key() {
    let mut fx = fmts_fixture();
    for f in [0, 1] {
        let (start, n) = fx.file(f);
        let span = start as usize * 2048..(start + n) as usize * 2048;
        let clear = masked(&fx.img.plain[span.clone()]);
        fx.img.image[span.clone()].copy_from_slice(&clear);
        fx.img.plain[span].copy_from_slice(&clear);
    }
    // Both records move past the 60-unit clip.
    let at = fx.file(2).0 as usize * 2048 + 8;
    for rec in [at, at + 16] {
        fx.img.image[rec + 8..rec + 12].copy_from_slice(&4000u32.to_be_bytes());
        fx.img.image[rec + 12..rec + 16].copy_from_slice(&4031u32.to_be_bytes());
    }
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0, 1, 2]),
        &[Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)],
    )
    .unwrap();
    assert_eq!(set.status().forensic, ForensicState::None);
    assert_eq!(calls.len(), 0);
    let mut r = set.title_reader(&fx.disc, 1, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 0, 60).unwrap(),
        fx.plain(fx.file(1).0, 60)
    );
}

/// A Stop ends the main title's sampling before its next read, whatever the source does.
#[test]
fn a_stop_ends_main_title_sampling_at_the_next_read() {
    let fx = fixture(&[stream(1, 90, None)], 1, &[&[0]]);
    let halt = Halt::new();
    let ctx = crate::ctx::Ctx::new(halt.clone());
    let ev = KeyEvidence::from_disc(&fx.disc, &mut fx.source(), KeyScope::WholeDisc, &ctx).unwrap();
    let mut src = fx.source();
    src.halt_after = Some((halt, Arc::new(Mutex::new(0))));
    let mut src = CountingSource::new(src);
    let log = src.log();
    let calls = Calls::default();
    let r = super::resolve::acquire(
        &ev,
        &mut Sampler::new(&mut src),
        &factory(&[Spec::keydb(&[K1], &calls)]),
        AcquireOptions::default(),
        &ctx,
        &FakeClock::default(),
    );
    assert!(matches!(r.map(|_| ()), Err(Error::Halted)));
    assert_eq!(log.count(), 1);
}

/// A Stop ends a forensic index's phase probe before its next read.
#[test]
fn a_stop_ends_a_phase_probe_at_the_next_read() {
    let fx = fmts_fixture();
    let mut src = fx.source();
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let layout = super::fmts::layout(&fs, &mut src).unwrap().expect("FMTS");
    let halt = Halt::new();
    src.halt_after = Some((halt.clone(), Arc::new(Mutex::new(0))));
    let mut src = CountingSource::new(src);
    let log = src.log();
    let r = super::fmts::phases(
        &mut src,
        &layout,
        &[F1, F2],
        ContentFormat::BdTs,
        Some(&halt),
    );
    assert!(matches!(r, Err(Error::Halted)));
    assert_eq!(log.count(), 1);
}

/// A set with no AACS key never hands out an AACS disc's ciphertext as decrypted output.
#[test]
fn a_keyless_set_never_passes_aacs_ciphertext() {
    let fx = two_units();
    let none = KeyRing::none();
    let mut w = none.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    let mut buf = vec![0xAAu8; ALIGNED_UNIT_LEN];
    w.read_sectors(fx.unit(0, 0), 3, &mut buf, true).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "blanked, not ciphertext");
    assert_eq!(w.blanked_units(), 1);
    let mut r = none.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(code(read(&mut r, &fx, 0, 0, 1)), E7022);

    let clear = fixture(&[stream(1, 4, None)], 1, &[&[0]]);
    let plain = clear.plain(clear.file(0).0, 4);
    let mut w = none
        .whole_disc_reader(&clear.disc, clear.source(), None)
        .unwrap();
    assert_eq!(read(&mut w, &clear, 0, 0, 4).unwrap(), plain);
    let mut r = none.title_reader(&clear.disc, 0, clear.source()).unwrap();
    assert_eq!(read(&mut r, &clear, 0, 0, 4).unwrap(), plain);

    // KS-5: clear TS whose CPI flags were left set is delivered intact.
    let mut stale = fixture(&[stream(1, 4, None)], 1, &[&[0]]);
    for u in 0..4 {
        let at = stale.unit(0, u) as usize * 2048;
        stale.img.image[at] |= 0xC0;
    }
    let mut w = none
        .whole_disc_reader(&stale.disc, stale.source(), None)
        .unwrap();
    assert_eq!(read(&mut w, &stale, 0, 0, 4).unwrap(), plain);
    let mut r = none.title_reader(&stale.disc, 0, stale.source()).unwrap();
    assert_eq!(read(&mut r, &stale, 0, 0, 4).unwrap(), plain);

    let hd = media_fx(Media::HdDvd, Some(K1), 1);
    let mut w = none.whole_disc_reader(&hd.disc, hd.source(), None).unwrap();
    assert_eq!(code(read(&mut w, &hd, 0, 0, 1)), E7013);
}

/// A proven piece's units share one key schedule per read.
#[test]
fn a_proven_lazy_piece_builds_one_key_schedule_per_read() {
    use crate::aacs::crypto::UNIT_KEY_SCHEDULES;
    let (fx, set, src) = lazy_b(&[K1, K2]);
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    read(&mut r, &fx, 1, 0, 2).unwrap();
    assert_eq!(set.proof_cache().get(fx.file(1).0), Some(Proof::Proven(1)));
    UNIT_KEY_SCHEDULES.with(|c| c.set(0));
    assert_eq!(
        read(&mut r, &fx, 1, 2, 8).unwrap(),
        fx.plain(fx.unit(1, 2), 8)
    );
    assert_eq!(UNIT_KEY_SCHEDULES.with(|c| c.get()), 1);
}

/// A garbled head that kept its flag and sync is blanked and counted after the proof too.
#[test]
fn on_arrival_a_garbled_unit_of_a_proven_piece_is_blanked() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| garble_keeping_sync(fx, 1, 7));
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    read(&mut r, &fx, 1, 0, 4).unwrap();
    assert_eq!(set.proof_cache().get(fx.file(1).0), Some(Proof::Proven(1)));
    let mut want = fx.plain(fx.unit(1, 7), 3);
    want[..ALIGNED_UNIT_LEN].fill(0);
    assert_eq!(read(&mut r, &fx, 1, 7, 3).unwrap(), want);
    assert_eq!(r.blanked_units(), 1);
}

/// Damaged units behind do not decide: the units ahead are read before any stop.
#[test]
fn on_arrival_damaged_units_behind_leave_the_verdict_to_those_ahead() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| {
        garble_keeping_sync(fx, 1, 0);
        garble_keeping_sync(fx, 1, 1);
    });
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    for u in [0, 1] {
        let got = read(&mut r, &fx, 1, u, 1).expect("damage, not E7022");
        assert_eq!(got, vec![0u8; ALIGNED_UNIT_LEN]);
    }
    assert_eq!(r.blanked_units(), 2);
    assert_eq!(
        read(&mut r, &fx, 1, 2, 1).unwrap(),
        fx.plain(fx.unit(1, 2), 1)
    );
}

/// KS-2 [BD]: an Aligned Unit is 3 sectors of the file, wherever its extents are cut.
#[test]
fn samples_keep_the_files_unit_grid_across_extents() {
    let fx = fixture(&[stream(1, 40, Some(K1))], 1, &[&[0]]);
    let (s, n) = fx.file(0);
    let cut = [(s, 4), (s + 4, n - 4)].map(|(start_lba, sector_count)| Extent {
        start_lba,
        sector_count,
    });
    let got = crate::keysource::encrypted_units_until(
        &mut fx.source(),
        &[&cut],
        ContentFormat::BdTs,
        8,
        &[],
        None,
        &|u| crate::keys::evidence::holds_ciphertext(u, ContentFormat::BdTs),
    );
    assert_eq!(got.len(), 8);
    assert!(
        got.iter().all(|u| opens(u, &K1)),
        "a sample is cut mid-unit"
    );
}

/// KS-1/KS-2 [BD]: a title's clear m2ts keeps the file's unit grid across its extents.
#[test]
fn keyless_title_read_keeps_the_files_unit_grid_across_extents() {
    let mut fx = fixture(&[stream(1, 40, None)], 1, &[&[0]]);
    let (s, n) = fx.file(0);
    fx.disc.titles[0].extents = [(s, 4), (s + 4, n - 4)]
        .map(|(start_lba, sector_count)| Extent {
            start_lba,
            sector_count,
        })
        .to_vec();
    let none = KeyRing::none();
    let mut r = none.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(read(&mut r, &fx, 0, 0, 40).unwrap(), fx.plain(s, 40));
    assert_eq!(r.blanked_units(), 0);
}

#[test]
fn a_stop_ends_the_piece_merge() {
    let fx = two_units();
    let halt = crate::halt::Halt::new();
    halt.cancel();
    let files = vec![vec![(5000, 3)]];
    let got = super::evidence::pieces(&fx.disc, &files, &[0], true, Some(&halt));
    assert!(matches!(got, Err(crate::error::Error::Halted)), "{got:?}");
}

// A live drive states no size; the key evidence takes the disc's to find a backup anchor.
#[test]
fn key_evidence_mounts_by_a_backup_anchor() {
    use crate::udf::fixture::{FaultyDisc, bad_sector};
    let fx = two_units();
    let mut reader = FaultyDisc::new(fx.source(), &[256], bad_sector, 0);
    let ctx = crate::ctx::Ctx::new(Halt::new());
    let got = KeyEvidence::from_disc(&fx.disc, &mut reader, KeyScope::WholeDisc, &ctx);
    assert!(got.is_ok(), "{:?}", got.err());
}

// 80 stream files, so the STREAM list spans several sectors, with its second one blank.
fn cut_stream_folder(declared: usize) -> Fx {
    let files: Vec<BdFile> = std::iter::once(stream(1, 10, Some(K1)))
        .chain((2..=80).map(|n| stream(n, 1, Some(K1))))
        .collect();
    let mut fx = fixture(&files, declared, &[&[0]]);
    cut_folder(&mut fx, "/BDMV/STREAM");
    fx
}

// Blank the second sector of the file list of the folder at `path`, so the list is cut short.
fn cut_folder(fx: &mut Fx, path: &str) {
    let mut src = fx.source();
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let dir = fs.find_dir(path).unwrap();
    let first = fs.extents_abs_at(&mut src, dir.meta_lba).unwrap()[0].lba;
    let at = (fs.metadata_start() + first - fs.partition_start() + 1) as usize * 2048;
    fx.img.image[at..at + 2048].fill(0);
    let fs = crate::udf::read_filesystem(&mut fx.source()).unwrap();
    assert!(fs.cut_short(fs.find_dir(path).unwrap()).is_some());
}

// Both decrypted-image readers of `set` refuse `fx` with a read error.
fn assert_no_image(set: &KeyRing, fx: &Fx) {
    let got = set
        .whole_disc_reader_keeping_names(&fx.disc, fx.source(), None)
        .err();
    assert!(matches!(got, Some(Error::DiscRead { .. })), "{got:?}");
    let mut r = set
        .whole_disc_reader(&fx.disc, fx.source(), None)
        .expect("a folder copy reads through this");
    let got = r.read_sectors(0, 1, &mut [0u8; 2048], false);
    assert!(matches!(got, Err(Error::DiscRead { .. })), "{got:?}");
}

// KS-1: a file the cut list hides would leave a decrypted image as ciphertext.
// One declared unit, several, and none each resolve on their own path.
#[test]
fn a_blank_stream_folder_sector_refuses_a_keyed_whole_disc_image() {
    for declared in [1, 2, 0] {
        let fx = cut_stream_folder(declared);
        let calls = Calls::default();
        let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
        assert_no_image(&set, &fx);
    }
}

#[test]
fn a_blank_stream_folder_sector_refuses_a_keyless_whole_disc_image() {
    assert_no_image(&KeyRing::none(), &cut_stream_folder(1));
}

#[test]
fn a_title_rip_of_a_cut_stream_folder_is_not_refused() {
    let fx = cut_stream_folder(1);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls)];
    let set = resolve(&fx, KeyScope::Titles(vec![0]), &specs).unwrap();
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 10).unwrap(),
        fx.plain(fx.unit(0, 0), 10)
    );
}

#[test]
fn a_clear_disc_with_a_cut_stream_folder_is_still_imaged() {
    let mut fx = cut_stream_folder(1);
    fx.disc.aacs = None;
    fx.disc.encrypted = false;
    let mut r = KeyRing::none()
        .whole_disc_reader(&fx.disc, fx.source(), None)
        .unwrap();
    r.read_sectors(0, 1, &mut [0u8; 2048], false).unwrap();
}

#[test]
fn a_keyed_folder_copy_of_a_cut_stream_folder_is_incomplete_not_refused() {
    let fx = cut_stream_folder(1);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let dest = tempfile::tempdir().unwrap();
    let opts = crate::disc::ExtractOptions {
        keys: Some(&set),
        ..Default::default()
    };
    let res = fx
        .disc
        .extract_tree(
            &mut fx.source(),
            dest.path(),
            &opts,
            &crate::ctx::Ctx::default(),
        )
        .expect("a folder copy finishes");
    assert!(!res.complete);
}

// A unit blanked by a read that then fails is counted by the read that repeats it, once.
#[test]
fn a_unit_blanked_in_a_failed_read_is_counted_once() {
    let mut fx = two_units();
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1, K2], &calls)]).unwrap();
    damage_seed(&mut fx, 0, 8);
    let b = fx.file(1).0;
    assert!(b > fx.file(0).0);
    let src = fx.source();
    src.kill(b + 1, b + 2);
    let mut w = set.whole_disc_reader(&fx.disc, src, None).unwrap();
    let from = fx.unit(0, 7);
    let count = (b + 3 - from) as u16;
    let mut buf = vec![0u8; usize::from(count) * 2048];
    let got = w.read_sectors(from, count, &mut buf, false);
    assert!(matches!(got, Err(Error::DiscRead { .. })), "{got:?}");
    read(&mut w, &fx, 0, 8, 1).unwrap();
    assert_eq!(w.blanked_units(), 1);
}

// KA9: a capture with no hash is named by the one derived from its title-key file.
#[test]
fn a_title_stop_names_the_disc_by_its_derived_hash() {
    let mut fx = fixture(
        &[stream(1, 10, Some(K1)), stream(2, 10, Some(K2))],
        2,
        &[&[0, 1]],
    );
    fx.disc.aacs.as_mut().unwrap().disc_hash = String::new();
    let (b, n) = fx.file(1);
    let mut src = fx.source();
    src.kill(b, b + n);
    let calls = Calls::default();
    let set = resolve_with(
        &fx,
        &mut src,
        KeyScope::WholeDisc,
        &[Spec::keydb(&[K1], &calls)],
        AcquireOptions::default(),
        &FakeClock::default(),
    )
    .unwrap();
    src.heal();
    let derived = fx.disc.media_id().disc_hash;
    let want = crate::hex::strip_hex_prefix(&derived);
    assert!(!want.is_empty());
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    match read(&mut r, &fx, 1, 0, 1) {
        Err(Error::NoDiscKey { disc_hash }) => assert_eq!(disc_hash, want),
        other => panic!("expected E7022, got {:?}", other.err()),
    }
}

#[test]
fn a_thin_piece_still_lends_its_units() {
    for declared in [2, 0] {
        let fx = fixture(
            &[
                stream(1, 3, Some(K2)),
                stream(2, 3, Some(K2)),
                stream(3, 3, Some(K2)),
            ],
            declared,
            &[&[0, 1], &[1, 2]],
        );
        let calls = Calls::default();
        let set = resolve(
            &fx,
            KeyScope::Titles(vec![0, 1]),
            &[Spec::online(&[K2], &calls)],
        )
        .unwrap_or_else(|e| panic!("{declared} declared: refused: {e}"));
        let asked = calls.of("online");
        assert_eq!(asked.len(), 1, "{declared} declared");
        assert!(asked[0].samples >= 8, "{declared} declared");
        assert!(set.status().keyed >= 2, "{declared} declared");
    }
}

// A request that had to borrow thin pieces' units and brought no key refuses nothing: those
// pieces are proven on arrival, as they were.
#[test]
fn a_borrowed_request_without_a_key_does_not_refuse_the_other_titles() {
    for declared in [2, 0] {
        let fx = fixture(
            &[
                stream(1, 90, Some(K1)),
                stream(2, 3, Some(K2)),
                stream(3, 3, Some(K2)),
                stream(4, 3, Some(K2)),
            ],
            declared,
            &[&[0], &[1, 2], &[2, 3]],
        );
        let calls = Calls::default();
        let set = resolve(
            &fx,
            KeyScope::Titles(vec![0, 1, 2]),
            &[Spec::online(&[K1], &calls)],
        )
        .unwrap_or_else(|e| panic!("{declared} declared: refused: {e}"));
        assert!(set.status().keyed >= 1, "{declared} declared");
    }
}

// An HD DVD feature of 4098 packs with an NV_PCK every 100 and at each of `navs`: `audio`
// packs can be checked against a key, the video packs cannot.
fn hd_windowed_packs(navs: &[(usize, u16)], audio: impl Fn(usize) -> bool) -> Vec<u8> {
    use crate::aacs::hddvd::tests::{audio_pack, cpi, nav_pack, video_pack};
    (0..4098usize)
        .flat_map(|i| match navs.iter().find(|n| n.0 == i) {
            Some(&(_, ptr)) => nav_pack(&cpi(ptr, i as u32 + 1)),
            None if i % 100 == 0 => nav_pack(&cpi(1, i as u32 + 1)),
            None if audio(i) => audio_pack(i as u8 | 1),
            None => video_pack(i as u8),
        })
        .collect()
}

#[test]
fn a_damaged_pack_in_two_windows_counts_once() {
    // Title Key 2's one checkable pack, 2101, lies in the first two proof windows.
    let packs = hd_windowed_packs(&[(2100, 2), (2110, 1)], |i| {
        i == 2101 || (i % 3 == 1 && !(2100..2110).contains(&i))
    });
    let mut fx = hddvd_fx(
        packs,
        2,
        &[(0, 2100, K1), (2100, 2110, K2), (2110, 4098, K1)],
    );
    let at = (fx.file(0).0 as usize + 2101) * 2048;
    fx.img.image[at + 1800] ^= 1;
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1, K2], &calls)],
    )
    .expect("one damaged pack does not refuse the disc");
    assert_eq!(set.0.key_nums, [1, 2]);
    assert!(!set.status().best_effort);
}

// A set over `spans` (`(start, sectors)`), holding nothing else.
fn ring_over(spans: &[(u32, u32)]) -> KeyRing {
    KeyRing(Arc::new(Inner {
        spans: spans.iter().map(|&(s, n)| (s, n, u64::from(s))).collect(),
        ..Inner::default()
    }))
}

#[test]
fn extent_cover_is_exact_and_fast() {
    let ext = |start_lba: u32, sector_count: u32| Extent {
        start_lba,
        sector_count,
    };
    let ring = ring_over(&[(0, 10), (20, 10), (30, 10), (38, 10)]);
    assert!(!ring.covers_extents(&[ext(5, 20)]), "a gap");
    assert!(ring.covers_extents(&[ext(22, 15)]), "adjacent spans");
    assert!(ring.covers_extents(&[ext(32, 14)]), "overlapping spans");
    assert!(ring.covers_extents(&[ext(500, 0)]), "an empty extent");
    let top = ring_over(&[(u32::MAX - 10, 20)]);
    assert!(top.covers_extents(&[ext(u32::MAX - 10, 20)]));

    let spans: Vec<(u32, u32)> = (0..3000).map(|i| (i * 10, 5)).collect();
    let extents: Vec<Extent> = spans.iter().map(|&(s, n)| ext(s, n)).collect();
    let ring = ring_over(&spans);
    STEPS.with(|n| n.set(0));
    assert!(ring.covers_extents(&extents));
    let steps = STEPS.with(Cell::get);
    assert!(steps > 0 && steps <= 3000 * 16, "{steps} comparisons");
}

// The spans of a keyless one-title set put on the file grid over `src`.
fn file_grid_spans(title: &DiscTitle, src: &mut dyn SectorSource) -> Vec<UnitSpan> {
    let set = KeyRing::keyless_for(title, ContentFormat::BdTs);
    let set = set.on_file_grid(title, src, &Halt::new()).unwrap();
    set.0.spans.clone()
}

#[test]
fn a_keyless_sets_file_list_is_read_in_batched_commands() {
    let files: Vec<BdFile> = (1..=40).map(|n| stream(n, 1, Some(K1))).collect();
    let fx = fixture(&files, 1, &[&[0]]);
    let mut direct = CountingSource::new(fx.source());
    let direct_log = direct.log();
    let capacity = direct.capacity_sectors();
    let fs = crate::udf::read_filesystem_sized(&mut direct, capacity).unwrap();
    crate::whole_disc::content_files_in(&fs, &mut direct).unwrap();

    let title = &fx.disc.titles[0];
    let mut counted = CountingSource::new(fx.source());
    let log = counted.log();
    let spans = file_grid_spans(title, &mut counted);
    assert_eq!(spans, file_grid_spans(title, &mut fx.source()));
    assert!(
        log.count() * 3 <= direct_log.count(),
        "{} commands for the file list, the direct walk {}",
        log.count(),
        direct_log.count()
    );
}

#[test]
fn no_main_samples_are_read_when_only_a_service_is_asked() {
    let fx = fixture(
        &[stream(1, 90, Some(K1)), stream(2, 90, Some(K2))],
        2,
        &[&[0], &[1]],
    );
    let ctx = crate::ctx::Ctx::new(Halt::new());
    let scope = KeyScope::Titles(vec![0, 1]);
    let ev = KeyEvidence::from_disc(&fx.disc, &mut fx.source(), scope, &ctx).unwrap();
    let mut src = CountingSource::new(fx.source());
    let log = src.log();
    let calls = Calls::default();
    let f = factory(&[Spec::online(&[K1, K2], &calls)]);
    super::resolve::acquire(
        &ev,
        &mut Sampler::new(&mut src),
        &f,
        AcquireOptions::default(),
        &ctx,
        &FakeClock::default(),
    )
    .unwrap();
    // A main-title sample read is 15 units in one command.
    let reads = log.reads();
    assert!(reads.iter().all(|&(_, n)| n != 45), "{reads:?}");
}

// The FMTS disc with an `/AACS` list long enough that its second sector, blank here, hides
// the segment table.
fn cut_aacs_folder() -> Fx {
    let mut files = vec![
        stream(1, 10, Some(K1)),
        BdFile::new("BDMV/STREAM/00002.fmts", 180, Some(K2)),
        BdFile::new("AACS/IndividualSegment.tbl", 1, None),
    ];
    files.extend((0..80).map(|n| BdFile::new(format!("AACS/A_PAD_{n:03}.BIN"), 1, None)));
    let mut fx = fixture(&files, 2, &[&[0], &[1], &[0, 1]]);
    fx.disc.format = DiscFormat::Fmts;
    let mut src = fx.source();
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let dir = fs.find_dir("/AACS").unwrap();
    let first = fs.extents_abs_at(&mut src, dir.meta_lba).unwrap()[0].lba;
    let at = (fs.metadata_start() + first - fs.partition_start() + 1) as usize * 2048;
    fx.img.image[at..at + 2048].fill(0);
    let fs = crate::udf::read_filesystem(&mut fx.source()).unwrap();
    assert!(fs.cut_short(fs.find_dir("/AACS").unwrap()).is_some());
    fx
}

#[test]
fn a_cut_aacs_folder_that_hides_the_segment_table_is_reported() {
    let fx = cut_aacs_folder();
    let ctx = crate::ctx::Ctx::new(Halt::new());
    let (ev, events) = crate::testlog::capture(|| {
        KeyEvidence::from_disc(&fx.disc, &mut fx.source(), KeyScope::WholeDisc, &ctx)
    });
    assert!(ev.unwrap().fmts.is_none(), "the table is hidden");
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "freemkv::keys")
        .collect();
    assert_eq!(warns.len(), 1, "{events:?}");
    assert!(
        warns[0].fields.iter().any(|f| f.0 == "sector"),
        "{events:?}"
    );
}

#[test]
fn a_source_with_base_keys_but_no_segment_keys_is_no_missing_entry() {
    use crate::aacs::trace::KeyNode;
    let fx = fmts_fixture();
    let calls = Calls::default();
    let trace = Mutex::new(ResolutionTrace::default());
    let opts = AcquireOptions {
        trace: Some(&trace),
        ..Default::default()
    };
    let r = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![2]),
        &[Spec::keydb(&[K1, K2], &calls)],
        opts,
        &FakeClock::default(),
    );
    assert_eq!(code(r), E7026);
    let trace = trace.lock().unwrap();
    let steps = &trace.keys;
    assert!(steps[0].path.contains(&KeyNode::FoundUnitKeys), "{steps:?}");
    assert_eq!(
        steps.last().unwrap().path,
        [KeyNode::MatchedDisc, KeyNode::NoDerivableKey],
        "{steps:?}"
    );
    assert!(
        steps.iter().all(|k| !k.path.contains(&KeyNode::NoEntry)),
        "{steps:?}"
    );
}

#[test]
fn a_request_that_needs_no_thin_piece_holds_none() {
    let mut fx = fixture(
        &[
            stream(1, 3, Some(K2)),
            stream(2, 3, Some(K2)),
            stream(3, 8, Some(K2)),
        ],
        2,
        &[&[0, 1], &[1, 2]],
    );
    // The first title is the larger one: its thin piece is looked at first.
    fx.disc.titles[0].size_bytes = 1 << 30;
    let calls = Calls::default();
    resolve(
        &fx,
        KeyScope::Titles(vec![0, 1]),
        &[Spec::online(&[K2], &calls)],
    )
    .unwrap();
    let asked = calls.of("online");
    assert_eq!(asked.len(), 1);
    let thin: Vec<Vec<u8>> = (0..3).map(|u| fx.raw(fx.unit(0, u), 1)).collect();
    assert!(asked[0].units.iter().all(|u| !thin.contains(u)));
}

#[test]
fn a_good_pack_in_two_windows_still_outweighs_a_damaged_one() {
    // Pack 2101 lies in the first two proof windows, pack 1001 in the first only.
    let packs = hd_windowed_packs(&[], |i| i == 1001 || i == 2101);
    let mut fx = hddvd_fx(packs, 1, &[(0, 4098, K1)]);
    let at = (fx.file(0).0 as usize + 1001) * 2048;
    fx.img.image[at + 1800] ^= 1;
    let calls = Calls::default();
    let set = resolve(
        &fx,
        KeyScope::Titles(vec![0]),
        &[Spec::keydb(&[K1], &calls)],
    )
    .expect("the key opens more than it fails");
    assert_eq!(set.0.key_nums, [1]);
    assert!(!set.status().best_effort);
}

#[test]
fn a_hidden_segment_table_blanks_what_the_unit_key_does_not_open() {
    let mut fx = cut_aacs_folder();
    for u in 4..8 {
        fx.reencrypt(1, u, &K3);
    }
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls)];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    let got = read(&mut w, &fx, 1, 0, 60).unwrap();
    let mut want = fx.plain(fx.unit(1, 0), 60);
    want[4 * ALIGNED_UNIT_LEN..8 * ALIGNED_UNIT_LEN].fill(0);
    assert!(
        got == want,
        "units under another key come out blank, the rest plain"
    );
    assert_eq!(w.blanked_units(), 4);
}

#[test]
fn keyed_files_of_a_hidden_segment_table_are_not_lazy() {
    let fx = cut_aacs_folder();
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls)];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    let s = set.status();
    assert!(s.keyed > 0, "{s:?}");
    assert_eq!((s.clear, s.lazy), (0, 0), "{s:?}");
    assert!(set.lazy().is_empty());
}

#[test]
fn a_keyless_set_with_no_file_list_keeps_the_title_grid() {
    let mut title = DiscTitle::empty();
    title.extents = [(1000, 4), (2000, 8)]
        .iter()
        .map(|&(start_lba, sector_count)| Extent {
            start_lba,
            sector_count,
        })
        .collect();
    let mut src = MemSource::new(vec![0; 3000 * 2048]);
    assert_eq!(
        file_grid_spans(&title, &mut src),
        [(1000, 4, 1000), (2000, 8, 1999)]
    );
}

// An AACS disc whose title-key file was not read: encrypted, with no AACS state.
fn lose_the_key_file(fx: &mut Fx) {
    fx.disc.aacs = None;
    fx.disc.aacs_error = Some(Error::AacsKeyFileUnreadable);
}

#[test]
fn an_unreadable_key_file_never_passes_ciphertext() {
    let mut fx = two_units();
    lose_the_key_file(&mut fx);
    let none = KeyRing::none();
    let mut r = none.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(code(read(&mut r, &fx, 0, 0, 1)), E7022);
    let mut w = none.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    let got = read(&mut w, &fx, 0, 0, 1).unwrap();
    assert!(got.iter().all(|&b| b == 0), "ciphertext passed on");
    assert_eq!(w.blanked_units(), 1);
}

#[test]
fn an_unreadable_key_file_refuses_hddvd_ciphertext_in_a_copy() {
    let mut fx = media_fx(Media::HdDvd, Some(K1), 1);
    lose_the_key_file(&mut fx);
    let none = KeyRing::none();
    let mut w = none.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    assert_eq!(code(read(&mut w, &fx, 0, 0, MEDIA_UNITS)), E7013);
}

/// A source that failed on the base content outlives a forensic set that is short, or that
/// opens neither parity: the refusal is its failure (E7028), not E7026.
#[test]
fn a_dead_sources_failure_outlives_an_unusable_forensic_set() {
    let fx = fmts_fixture();
    for fmts in [vec![F1], vec![WRONG, WRONG]] {
        let calls = Calls::default();
        let mut a = Spec::online(&[K2], &calls);
        a.who = "a";
        a.fails = Some(|| Error::KeyServiceUnavailable);
        let mut b = Spec::online(&[K2], &calls);
        b.who = "b";
        b.fmts = fmts;
        let r = resolve(
            &fx,
            KeyScope::Titles(vec![0, 1, 2]),
            &[Spec::keydb(&[K1], &calls), a, b],
        );
        assert_eq!(code(r), E7028);
    }
}

#[test]
fn an_unreadable_key_file_still_passes_clear_content() {
    for media in MEDIA {
        let mut fx = media_fx(media, None, 1);
        lose_the_key_file(&mut fx);
        let none = KeyRing::none();
        let want = fx.plain(fx.file(0).0, MEDIA_UNITS);
        let mut r = none.title_reader(&fx.disc, 0, fx.source()).unwrap();
        let got = read(&mut r, &fx, 0, 0, MEDIA_UNITS).unwrap();
        assert_eq!(got, want, "{media:?}: title");
        let mut w = none.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
        let got = read(&mut w, &fx, 0, 0, MEDIA_UNITS).unwrap();
        assert_eq!(got, want, "{media:?}: whole disc");
    }
}

// A file whose extents split an aligned unit: an image copy loses that unit, not the disc.
#[test]
fn an_image_copy_blanks_a_unit_split_between_extents() {
    use crate::udf::fixture::MemDisc;
    let mut plain = vec![0u8; 4 * ALIGNED_UNIT_LEN];
    plain
        .chunks_mut(192)
        .for_each(|p| (p[0], p[4], p[5]) = (0xC0, 0x47, 9));
    let mut wire = plain.clone();
    for unit in wire.chunks_mut(ALIGNED_UNIT_LEN) {
        assert!(encrypt_unit(unit, &K1));
    }
    let source = || {
        let mut disc = MemDisc::new();
        disc.put_bytes(100, &wire[..4 * 2048]);
        disc.put_bytes(300, &wire[4 * 2048..]);
        disc
    };
    let fx = two_units();
    let mut set = KeyRing::keyed_for_test(&fx.disc, K1, &[(100, 104), (300, 308)]);
    Arc::get_mut(&mut set.0).unwrap().spans = vec![(100, 4, 100), (300, 8, 299)];
    // Unit 1 is sector 103, then 300 and 301.
    let mut want = masked(&plain);
    want[3 * 2048..6 * 2048].fill(0);

    let mut r = set
        .decrypting(source(), None, StopKind::Image, false)
        .unwrap();
    let ctx = crate::ctx::Ctx::default();
    r.observe(&ctx);
    let (mut a, mut b) = (vec![1u8; 4 * 2048], vec![1u8; 8 * 2048]);
    assert_eq!(r.read_sectors(100, 4, &mut a, false).unwrap(), a.len());
    assert_eq!(r.read_sectors(300, 8, &mut b, false).unwrap(), b.len());
    assert!(masked(&[a, b].concat()) == want);
    assert_eq!(r.blanked_units(), 1);
    // The run's loss counters hear of it too.
    assert_eq!(ctx.stats.snapshot().units_blanked, 1);

    // Sector by sector: the same bytes, counted once.
    let mut r = set
        .decrypting(source(), None, StopKind::Image, false)
        .unwrap();
    let mut got = Vec::new();
    for lba in (100..104).chain(300..308) {
        let mut one = vec![1u8; 2048];
        r.read_sectors(lba, 1, &mut one, false).unwrap();
        got.extend(one);
    }
    assert!(masked(&got) == want);
    assert_eq!(r.blanked_units(), 1);

    // A title rip still stops.
    let mut r = set
        .decrypting(source(), None, set.title_stop(), false)
        .unwrap();
    let got = r.read_sectors(300, 1, &mut [0u8; 2048], false);
    assert!(matches!(got, Err(Error::DecryptFailed)), "{got:?}");
}

// A unit that is clear on the disc is kept though its second part looks flagged.
#[test]
fn an_image_copy_keeps_a_clear_unit_split_between_extents() {
    use crate::udf::fixture::MemDisc;
    let mut plain = vec![0u8; 4 * ALIGNED_UNIT_LEN];
    plain
        .chunks_mut(192)
        .for_each(|p| (p[0], p[4], p[5]) = (0xC0, 0x47, 9));
    plain[ALIGNED_UNIT_LEN..2 * ALIGNED_UNIT_LEN]
        .chunks_mut(192)
        .for_each(|p| p[0] = 0);
    // The second part starts here, inside a packet.
    plain[ALIGNED_UNIT_LEN + 2048] = 0xC0;
    let mut wire = plain.clone();
    for (i, unit) in wire.chunks_mut(ALIGNED_UNIT_LEN).enumerate() {
        assert!(i == 1 || encrypt_unit(unit, &K1));
    }
    let mut disc = MemDisc::new();
    disc.put_bytes(100, &wire[..4 * 2048]);
    disc.put_bytes(300, &wire[4 * 2048..]);
    let fx = two_units();
    let mut set = KeyRing::keyed_for_test(&fx.disc, K1, &[(100, 104), (300, 308)]);
    Arc::get_mut(&mut set.0).unwrap().spans = vec![(100, 4, 100), (300, 8, 299)];

    let mut r = set.decrypting(disc, None, StopKind::Image, false).unwrap();
    let (mut a, mut b) = (vec![1u8; 4 * 2048], vec![1u8; 8 * 2048]);
    assert_eq!(r.read_sectors(100, 4, &mut a, false).unwrap(), a.len());
    assert_eq!(r.read_sectors(300, 8, &mut b, false).unwrap(), b.len());
    assert!(masked(&[a, b].concat()) == masked(&plain));
    assert_eq!(r.blanked_units(), 0);
}

// A blank sector may have been the next NV_PCK: the packs behind it name no key until one comes,
// so they do not count against the key in force before it.
#[test]
fn packs_after_a_lost_nv_pck_do_not_count_against_the_key() {
    use crate::aacs::hddvd::tests::{audio_pack, cpi, nav_pack};
    let packs: Vec<u8> = (0..60usize)
        .flat_map(|i| match i {
            0 | 10 | 16 => nav_pack(&cpi(1, i as u32 + 1)),
            _ => audio_pack(i as u8 | 1),
        })
        .collect();
    let mut fx = hddvd_fx(packs, 1, &[(0, 60, K1)]);
    let opened = |fx: &Fx| {
        let calls = Calls::default();
        let specs = [Spec::keydb(&[K1], &calls)];
        let set = resolve(fx, KeyScope::Titles(vec![0]), &specs).expect("the key is right");
        set.0.key_nums.clone()
    };
    assert_eq!(opened(&fx), [1]);
    let at = (fx.file(0).0 as usize + 16) * 2048;
    fx.img.image[at..at + 2048].fill(0);
    assert_eq!(opened(&fx), [1]);
}

// A seed that lacks a key the disc's segment table names is not enough: the sources are asked.
#[test]
fn a_seed_that_lacks_an_index_key_is_not_enough() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let mut source = fmts_online(&calls);
    source.keys = vec![K1, K2];
    let mut seed = resolve(&fx, KeyScope::Titles(vec![2]), &[source]).expect("the seed");
    Arc::get_mut(&mut seed.0).unwrap().fmts_keys.truncate(1);
    let opts = AcquireOptions {
        seed: Some(&seed),
        ..Default::default()
    };
    let got = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![2]),
        &[Spec::keydb(&[K1, K2], &calls)],
        opts,
        &FakeClock::default(),
    );
    assert_eq!(code(got), E7026);
}

// A seed holding every key the segment table names is enough.
#[test]
fn a_seed_with_every_index_key_is_used() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let mut source = fmts_online(&calls);
    source.keys = vec![K1, K2];
    let seed = resolve(&fx, KeyScope::Titles(vec![2]), &[source]).expect("the seed");
    let opts = AcquireOptions {
        seed: Some(&seed),
        ..Default::default()
    };
    let set = resolve_with(
        &fx,
        &mut fx.source(),
        KeyScope::Titles(vec![2]),
        &[Spec::keydb(&[K1, K2], &calls)],
        opts,
        &FakeClock::default(),
    )
    .expect("the seed is enough");
    assert_eq!(set.status().forensic, ForensicState::Resolved);
    assert_eq!(set.0.fmts_keys, [F1, F2]);
}

// A clear unit whose flag is stale is kept when two extents split it: its sync bytes show it.
#[test]
fn an_image_copy_keeps_a_stale_flagged_unit_split_between_extents() {
    use crate::udf::fixture::MemDisc;
    let mut plain = vec![0u8; 4 * ALIGNED_UNIT_LEN];
    plain
        .chunks_mut(192)
        .for_each(|p| (p[0], p[4], p[5]) = (0xC0, 0x47, 9));
    let mut wire = plain.clone();
    for (i, unit) in wire.chunks_mut(ALIGNED_UNIT_LEN).enumerate() {
        assert!(i == 1 || encrypt_unit(unit, &K1));
    }
    let mut disc = MemDisc::new();
    disc.put_bytes(100, &wire[..4 * 2048]);
    disc.put_bytes(300, &wire[4 * 2048..]);
    let fx = two_units();
    let mut set = KeyRing::keyed_for_test(&fx.disc, K1, &[(100, 104), (300, 308)]);
    Arc::get_mut(&mut set.0).unwrap().spans = vec![(100, 4, 100), (300, 8, 299)];

    let mut r = set.decrypting(disc, None, StopKind::Image, false).unwrap();
    let (mut a, mut b) = (vec![1u8; 4 * 2048], vec![1u8; 8 * 2048]);
    assert_eq!(r.read_sectors(100, 4, &mut a, false).unwrap(), a.len());
    assert_eq!(r.read_sectors(300, 8, &mut b, false).unwrap(), b.len());
    assert!(masked(&[a, b].concat()) == masked(&plain));
    assert_eq!(r.blanked_units(), 0);
}
