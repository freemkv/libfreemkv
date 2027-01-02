//! Key sources — the layer that hands libfreemkv a disc's terminal Unit Keys.
//!
//! libfreemkv performs NO key lookup. An application resolves a disc's keys through one or more
//! [`KeySource`]s, each an adapter over a backing store (a keydb file, a key server) that
//! returns the disc's terminal **Unit Keys**
//! ([`crate::aacs::types::UnitKey`]), orchestrating derivation via the [`ResolveCtx`] handed to
//! it and libfreemkv's own crypto primitives. libfreemkv owns the crypto; a source owns only
//! PATH ORCHESTRATION.

use crate::aacs::types::HostCert;
use crate::aacs::types::{UnitKey, Vid};
use crate::error::Error;
use crate::sector::SectorSource;
use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::Arc;

/// Minimum encrypted-content unit samples a single online key request must carry.
///
/// The key service identifies a key by which of the submitted units it decrypts, so too few
/// samples can return a key that matches an incidental unit rather than the one asked about (a
/// false positive); this many make a request unambiguous. Canonical here so both
/// `freemkv-keysources`'s online source and libfreemkv's own requests, the FMTS forensic one
/// included ([`KeyRing::acquire`](crate::keys::KeyRing::acquire)), agree on one value.
pub const MIN_SAMPLE_UNITS: usize = 8;

/// A set of encrypted content-unit samples PROVEN to carry at least
/// [`MIN_SAMPLE_UNITS`] units — the online key request's proof-of-ownership.
///
/// "Parse, don't validate": the only constructor, [`DecodeSampleSet::new`], returns `None` for
/// an under-sized slice, so an online key request simply *cannot be built* from too few samples
/// — a compile-time obligation, not a runtime check a caller can forget.
#[derive(Clone)]
pub struct DecodeSampleSet(Vec<Vec<u8>>);

impl std::fmt::Debug for DecodeSampleSet {
    // Prints SHAPE only — a derived Debug dumped multi-MB of ciphertext verbatim into any log
    // that formats it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodeSampleSet")
            .field("units", &"<redacted>")
            .field("units_len", &self.0.len())
            .finish()
    }
}

impl DecodeSampleSet {
    /// Wrap `units` iff it carries at least [`MIN_SAMPLE_UNITS`] samples; `None`
    /// otherwise (the caller then skips the online source rather than sending an
    /// ambiguous request). This is the sole way to obtain a `DecodeSampleSet`.
    pub fn new(units: Vec<Vec<u8>>) -> Option<Self> {
        (units.len() >= MIN_SAMPLE_UNITS).then_some(Self(units))
    }

    /// The proven-sufficient samples. Guaranteed `>= MIN_SAMPLE_UNITS` in length.
    pub fn units(&self) -> &[Vec<u8>] {
        &self.0
    }

    /// Number of samples — always `>= MIN_SAMPLE_UNITS`.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always `false` (a `DecodeSampleSet` never holds fewer than `MIN_SAMPLE_UNITS`);
    /// provided so the type satisfies the usual `len`/`is_empty` pairing.
    pub fn is_empty(&self) -> bool {
        false
    }
}

/// The public AACS inputs a key source needs to look a disc up. Captured at
/// scan; carries no DERIVED secrets (no media key, VUK or plaintext unit key) —
/// only the disc identity and the on-disc AACS structures a source or key server
/// may key on. The on-disc structures are nonetheless key MATERIAL (the encrypted
/// title keys live in `unit_key_ro`), so [`Debug`] is hand-written and redacting;
/// see the impl below.
#[derive(Clone)]
pub struct DiscInputs {
    /// SHA-1 of `Unit_Key_RO.inf`, `0x`-prefixed hex. The value a keydb keys
    /// its per-disc entries by, and a key server identifies the disc with.
    pub disc_hash: String,
    /// Volume ID (16 bytes). `[0u8; 16]` when no authenticated handshake ran
    /// (e.g. an ISO/mapfile flow), which disables VID-keyed lookups.
    pub volume_id: [u8; 16],
    /// AACS major version (1 = V10 / BD AACS 1.0, 2 = V20+ / UHD). Drives the
    /// `Unit_Key_RO.inf` parse stride (48-byte V10 vs 64-byte V20/V21) when a
    /// keydb entry has a VUK to derive unit keys from. Defaults to 2.
    pub version: u8,
    /// Raw MKB bytes. Empty when not captured. Shared with the scanned
    /// [`crate::disc::AacsState`]: cloning `DiscInputs` never copies it.
    pub mkb: Arc<[u8]>,
    /// Raw `Unit_Key_RO.inf` bytes. Empty when not captured. Shared like `mkb`.
    pub unit_key_ro: Arc<[u8]>,
    /// Encrypted on-disc content sample units (each a 6144-byte aligned unit),
    /// for sources that validate a key server-side against real ciphertext
    /// (e.g. an online key service). Empty for sources that don't need them
    /// (a local keydb). Populated by the application — reading content requires
    /// the disc reader, which the library's scan does not retain — so
    /// [`crate::Disc::inputs`] leaves it empty for the caller to fill.
    pub samples: Vec<Vec<u8>>,
}

// Redacting Debug: a derived impl would print the Volume ID, the whole Unit_Key_RO.inf, the
// MKB and every ciphertext sample verbatim into a bug report's log.
impl std::fmt::Debug for DiscInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscInputs")
            .field("disc_hash", &self.disc_hash)
            .field("volume_id", &"<redacted>")
            .field("version", &self.version)
            .field("mkb", &"<redacted>")
            .field("mkb_len", &self.mkb.len())
            .field("unit_key_ro", &"<redacted>")
            .field("unit_key_ro_len", &self.unit_key_ro.len())
            .field("samples", &"<redacted>")
            .field("samples_len", &self.samples.len())
            .finish()
    }
}

/// A file of the disc.
pub struct DiscFile {
    /// Its name, without the folder.
    pub name: String,
    /// Its size.
    pub bytes: u64,
    /// Its bytes: all of them, or an error.
    pub data: Box<dyn std::io::Read + Send>,
}

/// A lazy view of a disc's AACS material, handed to [`KeySource::get_unit_keys`] so a
/// source can drive the derivation chain without holding the disc reader.
///
/// "Lazy" by contract: each accessor returns only what the source asks for, so a
/// source that already holds terminal Unit Keys never touches the MKB or
/// samples. (The backing [`DiscInputsCtx`] is populated from a scan-time [`DiscInputs`];
/// only [`bdplus_files`](Self::bdplus_files) reads the disc on demand.)
pub trait ResolveCtx {
    /// SHA-1 of `Unit_Key_RO.inf`, `0x`-prefixed hex — the per-disc lookup key.
    fn disc_hash(&self) -> &str;
    /// No longer used: no source asks for the disc's title.
    fn title(&self) -> Option<&str> {
        None
    }
    /// Volume ID, or `None` when no authenticated handshake ran (the all-zero
    /// sentinel) — VID-dependent derivation (`MK → VUK`) is then impossible.
    fn vid(&self) -> Option<Vid>;
    /// Raw MKB bytes (may be empty when not captured).
    fn mkb(&self) -> Result<&[u8], Error>;
    /// The disc's encrypted title keys, parsed from `Unit_Key_RO.inf` (or an HD DVD
    /// VTKF) the same way the library's resolver parses them ([`crate::aacs::inf::parse_title_keys`]),
    /// in on-disc order. Feed straight into [`crate::aacs::derive::decrypt_unit_key`].
    fn enc_title_keys(&self) -> Result<&[[u8; 16]], Error>;
    /// Up to `n` encrypted on-disc content sample units, for a source that
    /// validates a candidate server-side against real ciphertext.
    fn samples(&self, n: usize) -> Result<Vec<Vec<u8>>, Error>;
    /// Raw `Unit_Key_RO.inf` bytes, verbatim. Most sources derive locally from
    /// the parsed [`Self::enc_title_keys`]; a source that forwards the on-disc
    /// structure to a server doing its OWN derivation (an online key service)
    /// needs the unparsed blob. Empty when not captured. Defaults to empty so
    /// existing/foreign `ResolveCtx` impls keep compiling unchanged.
    fn unit_key_ro(&self) -> &[u8] {
        &[]
    }
    /// Every file `*.svm` of the disc's `BDSVM` folder (BD+), name and bytes as they are on the
    /// disc; not those of `BDSVM/BACKUP`. Empty when the disc has none, or for a ctx without
    /// a disc.
    ///
    /// Call it only for a service that asks for them, and once: they can be 256 MiB. From a
    /// live drive each call reads all of them into memory, and is an error when one cannot be
    /// read. Those of an image or a folder are read one by one as their `data` is, which may
    /// be later and on another thread.
    fn bdplus_files(&self) -> Result<Vec<DiscFile>, Error> {
        Ok(Vec::new())
    }
    /// The op's Stop token (stop design §2.7): a source waits on it, never past a Stop.
    /// `None` for a ctx built with no token. Defaulted so foreign impls compile unchanged.
    fn halt(&self) -> Option<&crate::halt::Halt> {
        None
    }
    /// The op's [`Liveness`](crate::halt::Liveness) (§2.7, T29): a source bumps it per
    /// byte moved and holds [`busy`](crate::halt::Liveness::busy) while a call is in
    /// flight. `None` when nothing watches the op. Defaulted like [`Self::halt`].
    fn progress(&self) -> Option<&crate::halt::Liveness> {
        None
    }
}

/// [`ResolveCtx`] over a scan-time [`DiscInputs`].
///
/// Pre-parses the encrypted title keys at construction (so `enc_title_keys` can
/// hand back a borrowed slice) at the version-appropriate `Unit_Key_RO.inf`
/// stride: [`DiscInputs::version`] is the disc's AACS major (1 → 48-byte V10 stride, else
/// 64-byte V20/V21 stride), matching the library resolver's dispatch.
pub struct DiscInputsCtx<'a> {
    inner: &'a DiscInputs,
    // The samples handed to sources: `inner.samples`, or a per-request set borrowed
    // from the resolver so a request never clones the inputs.
    samples: &'a [Vec<u8>],
    enc_keys: Cow<'a, [[u8; 16]]>,
    halt: Option<&'a crate::halt::Halt>,
    progress: Option<&'a crate::halt::Liveness>,
    // The disc and its capacity in sectors, for what is read only when a source asks for it.
    disc: Option<(RefCell<&'a mut dyn SectorSource>, u32)>,
}

/// The encrypted title keys of `inputs`, in on-disc order (see [`DiscInputsCtx::new`]).
pub(crate) fn parse_enc_title_keys(inputs: &DiscInputs) -> Vec<[u8; 16]> {
    use crate::aacs::inf::parse_title_keys;
    use crate::aacs::mkb::AacsVersion;
    if inputs.unit_key_ro.is_empty() {
        return Vec::new();
    }
    parse_title_keys(&inputs.unit_key_ro, AacsVersion::from_major(inputs.version))
        .map(|f| f.encrypted_keys.into_iter().map(|(_, k)| k).collect())
        .unwrap_or_else(|| {
            tracing::warn!("unit key file unparseable; no encrypted title keys");
            Vec::new()
        })
}

impl<'a> DiscInputsCtx<'a> {
    /// Build a context over `inputs`, parsing the encrypted title keys at the
    /// stride for the disc's own AACS major (`inputs.version`: 1 → 48-byte V10
    /// stride, else 64-byte V20/V21) — the single source of truth, no separate
    /// version argument to drift from it. An HD DVD `VTKF*.AACS` is detected by
    /// its magic ([`crate::aacs::inf::parse_title_keys`]).
    ///
    /// A malformed `unit_key_ro` parses to an empty key set rather than an error.
    pub fn new(inputs: &'a DiscInputs) -> Self {
        Self {
            inner: inputs,
            samples: &inputs.samples,
            enc_keys: Cow::Owned(parse_enc_title_keys(inputs)),
            halt: None,
            progress: None,
            disc: None,
        }
    }

    /// A context over `inputs` with `samples` in place of `inputs.samples` and the
    /// title keys already parsed by [`parse_enc_title_keys`]: nothing is copied or
    /// re-parsed per request.
    pub(crate) fn borrowed(
        inputs: &'a DiscInputs,
        samples: &'a [Vec<u8>],
        enc_keys: &'a [[u8; 16]],
    ) -> Self {
        Self {
            inner: inputs,
            samples,
            enc_keys: Cow::Borrowed(enc_keys),
            halt: None,
            progress: None,
            disc: None,
        }
    }

    /// The ctx the `keys` module hands every source (§2.12): `halt` and `progress`
    /// come back from [`ResolveCtx::halt`] and [`ResolveCtx::progress`].
    pub(crate) fn with_stop(
        self,
        halt: Option<&'a crate::halt::Halt>,
        progress: Option<&'a crate::halt::Liveness>,
    ) -> Self {
        Self {
            halt,
            progress,
            ..self
        }
    }

    // With the disc itself, `capacity` sectors long, to read from while a source is asked.
    pub(crate) fn with_disc(self, reader: &'a mut dyn SectorSource, capacity: u32) -> Self {
        Self {
            disc: Some((RefCell::new(reader), capacity)),
            ..self
        }
    }
}

impl ResolveCtx for DiscInputsCtx<'_> {
    fn disc_hash(&self) -> &str {
        &self.inner.disc_hash
    }
    fn vid(&self) -> Option<Vid> {
        if self.inner.volume_id == [0u8; 16] {
            None
        } else {
            Some(Vid(self.inner.volume_id))
        }
    }
    fn mkb(&self) -> Result<&[u8], Error> {
        Ok(&self.inner.mkb)
    }
    fn enc_title_keys(&self) -> Result<&[[u8; 16]], Error> {
        Ok(&self.enc_keys)
    }
    fn samples(&self, n: usize) -> Result<Vec<Vec<u8>>, Error> {
        Ok(self.samples.iter().take(n).cloned().collect())
    }
    fn unit_key_ro(&self) -> &[u8] {
        &self.inner.unit_key_ro
    }
    fn bdplus_files(&self) -> Result<Vec<DiscFile>, Error> {
        match &self.disc {
            Some((reader, capacity)) => {
                crate::keys::bdplus::files(&mut **reader.borrow_mut(), *capacity)
            }
            None => Ok(Vec::new()),
        }
    }
    fn halt(&self) -> Option<&crate::halt::Halt> {
        self.halt
    }
    fn progress(&self) -> Option<&crate::halt::Liveness> {
        self.progress
    }
}

/// The de-conflated result of a source's unit-key resolution: the keys it
/// produced (empty when none) PLUS why it produced them — so a caller can tell
/// a genuine "no entry for this disc" from a MATCHED disc that yielded no
/// derivable key. The bare `Vec` of [`KeySource::get_unit_keys`] cannot make
/// that distinction; [`KeySource::resolve_unit_keys`] carries it.
#[derive(Debug, Clone, Default)]
pub struct UnitKeyResolution {
    /// Terminal Unit Keys produced (empty = this source yielded none).
    pub keys: Vec<UnitKey>,
    /// The source matched this disc in its store (by hash / VID), even if it
    /// then derived no key. `false` = a genuine miss ("no entry").
    pub matched: bool,
    /// When `matched` and `keys` is empty: the derivation nodes walked AFTER the
    /// implicit `MatchedDisc` node — e.g. `[NoVid]` (had a Media Key, no VID) or
    /// `[NoDerivableKey]` (no material at all). Empty ⇒ the caller supplies a
    /// bare `NoDerivableKey`. Rendered only when `matched` and `keys` is empty; a `NoVid`
    /// beside partial keys still tells `KeyRing::acquire` the VID would help (KU J23).
    pub miss_path: Vec<crate::aacs::trace::KeyNode>,
    /// When `matched`: a booleans-and-lengths shape of the matched entry (no key
    /// material), for the application to log. `None` for a miss or a source kind
    /// with no such shape.
    pub matched_entry: Option<crate::aacs::trace::MatchedEntry>,
    /// Number of per-disc entries loaded in this source's store, when known — so
    /// a true-miss verdict can name the store size. `None` for a source that
    /// carries no such count.
    pub store_entries: Option<usize>,
}

/// A key source: an adapter over a backing store that resolves a disc's terminal
/// Unit Keys.
///
/// Dumb about *policy*, smart about *its own material*: given a [`ResolveCtx`] a source
/// orchestrates derivation down to Unit Keys using the library's boil-down crypto — never
/// re-implementing AES. Two explicit resolve ops, one per key kind:
/// [`get_unit_keys`](Self::get_unit_keys) (base per-CPS-unit),
/// [`get_fmts_indexes`](Self::get_fmts_indexes) (AACS 2.1 forensic set).
pub trait KeySource {
    /// Resolve this disc's base per-CPS-unit Unit Keys from this source. An empty
    /// `Vec` is a genuine "no key here"; `Err` is a source failure.
    fn get_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error>;

    /// De-conflated counterpart to [`get_unit_keys`](Self::get_unit_keys):
    /// besides the keys, report whether this disc MATCHED the source's store and
    /// (on a keyless match) why nothing was derivable — so the trace can render
    /// `matched disc > no VID > NO KEY` instead of a flat `no entry`.
    ///
    /// The default is coarse: forward to [`get_unit_keys`](Self::get_unit_keys)
    /// and report `matched = false`. A source that keys on a per-disc identity
    /// (a keydb) overrides this to set `matched`/`miss_path`/`matched_entry`.
    fn resolve_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<UnitKeyResolution, Error> {
        Ok(UnitKeyResolution {
            keys: self.get_unit_keys(ctx)?,
            ..Default::default()
        })
    }

    /// Resolve this disc's AACS 2.1 forensic index keys — the per-index keys the
    /// base Unit Key cannot open (see [`crate::aacs::segment`]) — ordered by
    /// forensic index (element `i` carries `UnitKey.idx == i`, forensic index
    /// `i + 1`). The source hands back the COMPLETE set it holds; the caller
    /// trusts any non-empty result as all of them and never assumes a fixed count.
    /// Defaults to empty: a source with no forensic material (a plain keydb) opts
    /// out, and only an FMTS disc's key acquisition ever calls this.
    fn get_fmts_indexes(&self, _ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error> {
        Ok(Vec::new())
    }

    /// The AACS host certificate(s) this source can supply for the live-drive
    /// SCSI mutual-auth handshake (the OEM/AACS baseline route), best first.
    /// libfreemkv passes `None` for `mkb`: the argument is reserved and will be
    /// removed at the next breaking window. A host cert unlocks the
    /// authenticated bus so the drive reports the Volume ID and bus key; it is
    /// **perishable** (revocable on a drive's HRL), so it is served by a source,
    /// never compiled in. A source holding no cert returns the empty vec.
    fn host_certs(&self, _mkb: Option<u32>) -> Vec<HostCert> {
        Vec::new()
    }

    /// [`host_certs`](Self::host_certs) under a Stop: what the scan calls. A source that can
    /// block while reading them (a keydb on a pipe) overrides this and returns
    /// [`Error::Halted`] once `halt` is cancelled; a composite forwards it. An unreadable store
    /// is no certificate, not an error. The default calls `host_certs`.
    fn host_certs_with_halt(
        &self,
        mkb: Option<u32>,
        _halt: Option<&crate::halt::Halt>,
    ) -> Result<Vec<HostCert>, Error> {
        Ok(self.host_certs(mkb))
    }

    /// A short, stable identifier for this source kind (`"keydb"`, `"online"`, …). For
    /// logging which source produced a key, and for composition/ordering. A format string,
    /// not user-facing English.
    fn label(&self) -> &'static str {
        "source"
    }

    /// Whether this source's answer depends on the content samples it is sent. `true` (the
    /// default): `KeyRing::acquire` asks it with the main title's samples when the disc declares
    /// one CPS unit, else with those of a piece no held key opens, piece by piece until it has
    /// answered twice with no key. It is never asked for base keys with fewer than
    /// [`MIN_SAMPLE_UNITS`] units, so give a keydb as a source of its own, not combined with one
    /// that needs samples. `false` (a keydb keyed by disc hash): asked once per acquire (KU §2.3
    /// step 8).
    fn answer_depends_on_samples(&self) -> bool {
        true
    }

    /// Whether this source's most recent failed request got NO answer at all (DNS, connect or
    /// idle stall: transport class). Only then does `acquire` retry it, until 60 s pass with no
    /// answer (KU §2.3 step 8, J13, J15). Default `false`: never retried, so a source that
    /// answered (a 5xx, 401, 429) is never asked twice.
    fn last_failure_was_transport(&self) -> bool {
        false
    }

    /// Whether this source derives keys from the disc's Volume ID it is sent (an online key
    /// service: Kvu = AES-G(Km, IDv), KS-16), so a Missing piece might open with the VID in
    /// hand (KU J23, E7034). Default `false`.
    fn uses_vid(&self) -> bool {
        false
    }
}

/// Read up to `n` ENCRYPTED 6144-byte aligned units from `title`'s body, raw (no decrypt):
/// the samples for [`DiscInputs::samples`]. "Encrypted" is the container's own flag: the
/// AACS CPI (`buf[0] & 0xc0`) for BD-TS, any pack flagged scrambled for a program stream
/// (HD DVD), never a look at the TS sync.
///
/// A Stop, a lost drive or a transport failure ends sampling with the units read so far and
/// no error. A short or empty result is not proof of clear content: check your `Halt` and
/// the drive.
pub fn read_encrypted_units(
    reader: &mut dyn SectorSource,
    title: &crate::disc::DiscTitle,
    n: usize,
) -> Vec<Vec<u8>> {
    let format = title.content_format;
    let flagged = |u: &[u8]| crate::aacs::content::aacs_unit_encrypted(u, format);
    let starts = crate::keys::evidence::clip_starts(&title.clips);
    let clips = crate::keys::evidence::by_clip(&title.extents, &starts);
    encrypted_units_until(reader, &clips, format, n, &[], None, &flagged)
}

// Up to `n` units of `clips` (each clip's extents) that `wanted` accepts, none touching a `skip`
// range `[start, end)`, sorted and disjoint (FMTS segments: their units carry a forensic key).
// A Stop on `halt` ends it before the next read, with what it has.
pub(crate) fn encrypted_units_until(
    reader: &mut dyn SectorSource,
    clips: &[&[crate::disc::Extent]],
    format: crate::disc::ContentFormat,
    n: usize,
    skip: &[(u32, u32)],
    halt: Option<&crate::halt::Halt>,
    wanted: &dyn Fn(&[u8]) -> bool,
) -> Vec<Vec<u8>> {
    use crate::aacs::content::{ALIGNED_UNIT_LEN, ALIGNED_UNIT_SECTORS};
    const CHUNK_UNITS: u32 = 15; // 45 sectors/read — under the drive transfer cap
    // Several evenly spaced points across EACH extent, not the midpoint onward: a title that
    // starts late or lands in a clear stretch must still yield samples. Without any, key
    // acquisition probes every stream file instead.
    const PROBES_PER_EXTENT: u32 = 8;
    // Reads that succeed with no wanted unit, from the start, before each further extent gets
    // one probe.
    const THIN_AFTER: u32 = 64;

    let mut out: Vec<Vec<u8>> = Vec::new();
    if n == 0 {
        return out;
    }
    let mut barren = 0u32;
    for extents in clips {
        let mut offset = 0u64;
        for ext in *extents {
            // A clip's BD units run on across its extents (KS-1, KS-2): start at the first one that
            // begins in this extent.
            let lead = match format {
                crate::disc::ContentFormat::BdTs => {
                    offset.next_multiple_of(ALIGNED_UNIT_SECTORS as u64) - offset
                }
                _ => 0,
            } as u32;
            offset += ext.sector_count as u64;
            let start_lba = ext.start_lba.saturating_add(lead);
            let total_units = ext.sector_count.saturating_sub(lead) / ALIGNED_UNIT_SECTORS;
            if total_units == 0 {
                continue;
            }
            let probes = if out.is_empty() && barren >= THIN_AFTER {
                1
            } else {
                PROBES_PER_EXTENT
            };
            // First unit not yet covered by an earlier probe: on a small extent the
            // probe windows overlap, and a re-read unit would be a duplicate sample.
            let mut next_unit = 0u32;
            for p in 1..=probes {
                // Probe at p/(P+1) of the extent: spreads P points across it while
                // skipping the clear nav at the very head.
                let probe = ((total_units as u64 * p as u64) / (u64::from(probes) + 1)) as u32;
                let unit = probe.max(next_unit);
                if unit >= total_units {
                    continue;
                }
                let units_this = CHUNK_UNITS.min(total_units - unit);
                next_unit = unit + units_this;
                // Saturate: start_lba comes from attacker-controlled UDF/MPLS extents;
                // near u32::MAX it would otherwise panic (debug) or wrap (release).
                // An over-capacity LBA fails as a read error, handled below.
                let lba = start_lba.saturating_add(unit.saturating_mul(ALIGNED_UNIT_SECTORS));
                let count = (units_this * ALIGNED_UNIT_SECTORS) as u16;
                if halt.is_some_and(|h| h.is_cancelled()) {
                    return out;
                }
                let mut buf = vec![0u8; count as usize * 2048];
                // `false` = no recovery retries; reader is the raw drive/file (no
                // decrypt decorator). A read error skips only THAT probe — it must not
                // abandon the rest of the extent (the old `break` blinded the sampler).
                match reader.read_sectors(lba, count, &mut buf, false) {
                    Ok(_) => {}
                    // A Stop, a dead bus or a gone source is not a bad probe: every remaining one
                    // would only re-hit the drive.
                    Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return out,
                    Err(_) => continue,
                }
                for i in 0..units_this as usize {
                    let o = i * ALIGNED_UNIT_LEN;
                    if o + ALIGNED_UNIT_LEN > buf.len() {
                        break;
                    }
                    let u = &buf[o..o + ALIGNED_UNIT_LEN];
                    let at = lba as u64 + (i as u64) * ALIGNED_UNIT_SECTORS as u64;
                    let skipped = u32::try_from(at).is_ok_and(|s| {
                        crate::keys::overlaps(skip, s, s.saturating_add(ALIGNED_UNIT_SECTORS))
                    });
                    if skipped {
                        continue;
                    }
                    if wanted(u) {
                        out.push(u.to_vec());
                        if out.len() >= n {
                            return out;
                        }
                    }
                }
                if out.is_empty() {
                    barren += 1;
                }
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "keysource_tests.rs"]
mod tests;
