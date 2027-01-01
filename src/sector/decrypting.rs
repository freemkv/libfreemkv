//! `DecryptingSectorSource` — wrap any [`SectorSource`] to apply
//! AACS / CSS in-place decryption on every read.
//!
//! The cipher code lives in [`crate::aacs`] and [`crate::css`]. After each read an AACS source
//! decrypts through its key map (per unit, or per pack on HD DVD; inside an armed prefetch
//! buffer the unit decrypt is deferred). A DVD goes through its title keys, or its one key,
//! which also blanks and counts the packs that key does not open. Any other source goes through
//! [`crate::decrypt::decrypt_sectors`] (a no-op for [`DecryptKeys::None`]).
//!
//! Composition: `Drive` → `DecryptingSectorSource` → caller sees
//! plaintext; `DecryptKeys::None` discs pass through unconditionally.

use crate::consts::BD_SOURCE_PACKET_BYTES;
use crate::decrypt::{DecryptKeys, HdLead, HdTrust, decrypt_sectors};
use crate::error::{E_CSS_KEY_MISSING, Result};
use std::sync::Arc;

use super::SectorSource;
use super::deferred::{Blanked, UNIT_SECTORS};

/// Decorator: read from `inner`, then run the configured
/// AACS / CSS decrypt over the bytes that landed in `buf`.
///
/// AACS decrypts EXCLUSIVELY through the installed `key_map`
/// (one key per CPS unit / segment, resolved up front); CSS self-descrambles on
/// its per-sector scramble flag; [`DecryptKeys::None`] is a pass-through.
pub struct DecryptingSectorSource<S: SectorSource> {
    inner: S,
    keys: DecryptKeys,
    /// Base LBA of the encrypted region currently being read — the clip /
    /// extent `start_lba` that AACS aligned units are anchored at. The unit-
    /// alignment gate measures `lba` relative to THIS, not absolute disc LBA 0,
    /// so a clip whose `start_lba` is not 3-aligned still gates correctly. Set
    /// per-extent via [`set_unit_base`]. `None` (the default): there is no implicit
    /// disc-LBA-0 grid, so an AACS content read fails loud until a base is set —
    /// callers of [`new`](Self::new) must anchor before reading AACS content.
    ///
    /// [`set_unit_base`]: Self::set_unit_base
    unit_base: Option<u32>,
    /// Encrypted-content map: every stream file's sorted/merged `(start_lba,
    /// sector_count)` (e.g. [`Disc::stream_content_ranges`](crate::Disc::stream_content_ranges)).
    /// When `Some`, an AACS unit outside these ranges is clear and passed through
    /// untouched: never decrypted, verified, or counted as loss. `None`: every unit is
    /// content. A CSS pack goes by its own scramble flag, whatever the ranges.
    content_ranges: Option<Arc<[(u32, u32)]>>,
    /// The AACS key map (see [`crate::decrypt::AacsKeyMap`]): each aligned unit is decrypted
    /// with its mapped key. A unit-key range is trusted; forensic units are checked one by one.
    /// `None` is a clear or CSS source (CSS self-descrambles in `decrypt_sectors`); AACS
    /// content read without a map fails loud on the first unit.
    key_map: Option<Arc<crate::decrypt::AacsKeyMap>>,
    /// The key set's on-arrival proof for pieces `resolve` could not prove up front
    /// (KU §2.4). `None` for every reader not built by a `KeyRing`.
    arrival: Option<Box<crate::keys::Arrival>>,
    /// What this reader lost so far: encrypted data it blanked, and CSS packs it left scrambled
    /// (see [`blanked_units`](Self::blanked_units)).
    blanked: BlankTally,
    /// The run that also hears of each blanked unit (`UnitBlanked`, `Stats`).
    ctx: Option<crate::ctx::Ctx>,
    /// Content-detected stage: `Some` until the first read reaches the verdict.
    detect: Option<Box<StageOptions>>,
    /// Loose BD-TS: a CPI-flagged unit that is clean TS is clear (its flag is stale).
    stale_cpi: bool,
    /// A loose file: the sector after the last read, when that read ended off the unit grid.
    slipped_to: Option<u32>,
    /// A PS the crack left keyless: a scrambled pack is keyed; with no key it is blanked when it
    /// proves ciphertext, refused (E7023) when the rest of the title does too, else passed. In a
    /// loose file no key is searched for: clear packs with stray bits pass, else it is refused.
    watch_css: bool,
    /// The title's extents, for a scan from a scrambled pack its clear sample did not reach.
    css_rest: Option<(Vec<crate::disc::Extent>, u16, crate::Halt)>,
    /// The rest of the title is scanned for packs nothing could judge while no more of its
    /// sectors than this are left: past those the last scan may have tried.
    css_scan_below: u64,
    /// The same for packs that fail a check, after a scan that gave no key for them.
    css_cut_below: u64,
    /// What the marked packs of the last of those scans are.
    css_seen: crate::css::verify::Marks,
    /// The key the last of those scans found, when the packs then in hand did not take it.
    css_ahead: Option<[u8; 5]>,
    /// Ends the crack scan `css_titles` may start.
    css_halt: Option<crate::Halt>,
    /// An MPEG-PS title read with no key: a pack that proves to be ciphertext is blanked, and a
    /// read or a run of reads full of them is refused (E7022).
    watch_aacs: bool,
    /// Ciphertext packs in a row, over reads, with no pack between them that reads as plain.
    aacs_run: usize,
    /// The sector after the last such read, and whether its last NV_PCK names a key.
    aacs_nav: Option<(u32, bool)>,
    /// A pack marked scrambled read as plain in it: the marks of this title are stale.
    aacs_stray: bool,
    /// Packs nothing can judge were passed on, and the log said so.
    aacs_told: bool,
    /// The crack's verdict was scrambled-but-uncrackable: every read refuses (E7023, or E7022
    /// for an HD DVD's file).
    refused: bool,
    /// A loose file that shows an HD DVD's NV_PCK: a scrambled pack needs an AACS key.
    loose_hd: bool,
    /// HD DVD: the EVOs recorded in several places, so that a look-back stays in its file.
    hd_extents: Arc<[HdExtent]>,
    /// HD DVD: the sector after the last read and what its last NV_PCK says there, so a read
    /// that continues it decrypts the packs before its first NV_PCK. The inner `None`: a
    /// look-back found no NV_PCK, and the next would not either. The outer `None`: no pack
    /// needed one, so nobody looked, and the next read does if it needs one.
    hd_lead: Option<(u32, Option<HdLead>)>,
    /// HD DVD: the single sector whose last recovery read failed; a look-back stops at it unread.
    hd_bad: Option<u32>,
    // HD DVD: the buffer for reads beside a read, kept so a read that does not continue the
    // last one allocates nothing.
    hd_tmp: Vec<u8>,
    css_titles: Option<crate::css::disc::DiscKeys>,
}

// HD DVD: how far back a read that starts mid-EVOBU looks for the NV_PCK leading it. An EVOBU
// lasts at most about a second (under 2000 packs at 30 Mbit/s).
const HD_LOOKBACK_SECTORS: u32 = 4096;
// HD DVD: how far on from a hole the packs are checked against the CPI before it. They end at
// the next NV_PCK, so an EVOBU's length bounds these too.
const HD_JUDGE_SECTORS: u32 = 4096;
// HD DVD: the most sectors one read beside a read takes, backward or forward.
const HD_SIDE_SECTORS: u32 = 64;

// HD DVD: packs after a hole that must fail their payload check, none passing, before the CPI
// from before the hole is stale for all of them. A stale CPI fails every check (random bytes
// pass one in 2^16); a damaged pack fails only its own.
const HD_STALE_FAILURES: u32 = 2;

// A keyless program stream: ciphertext packs in a row, over several reads, that end the title.
// More than the two that do within one read, as separate reads may lie far apart.
const AACS_RUN: usize = 4;

/// One extent `[start, end)` of an HD DVD EVO recorded in several places on the disc.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HdExtent {
    start: u32,
    end: u32,
    // Where the extent before it in the file ends; `None` for the file's first.
    prev_end: Option<u32>,
}

impl HdExtent {
    /// The extents of every file in `files` (`(start, sectors)` in file order, adjacent ones
    /// joined) that has more than one, sorted by start.
    pub(crate) fn of_split_files(files: &[Vec<(u32, u32)>]) -> Vec<HdExtent> {
        let mut out = Vec::new();
        for file in files.iter().filter(|f| f.len() > 1) {
            let mut prev_end = None;
            for &(start, sectors) in file {
                let end = start.saturating_add(sectors);
                out.push(HdExtent {
                    start,
                    end,
                    prev_end,
                });
                prev_end = Some(end);
            }
        }
        out.sort_by_key(|x| x.start);
        out.dedup_by_key(|x| x.start);
        out
    }

    // The extent of `all` that starts at `lba`.
    fn starting_at(all: &[HdExtent], lba: u32) -> Option<&HdExtent> {
        let i = all.binary_search_by_key(&lba, |x| x.start).ok()?;
        all.get(i)
    }

    // Where the file whose extent ends at `end` goes on.
    fn following(all: &[HdExtent], end: u32) -> Option<u32> {
        let next = all.iter().find(|x| x.prev_end == Some(end));
        next.map(|x| x.start)
    }

    // How far back from `end` the sectors belong together: the last start before it, or LBA 0.
    fn floor(all: &[HdExtent], end: u32) -> u32 {
        let i = all.partition_point(|x| x.start < end);
        i.checked_sub(1).map_or(0, |i| all[i].start)
    }

    // How far on from `lba` they do: the end of its extent, or the next start.
    fn ceiling(all: &[HdExtent], lba: u32) -> u32 {
        let i = all.partition_point(|x| x.start <= lba);
        let own = i.checked_sub(1).map(|i| all[i].end).filter(|&e| lba < e);
        own.or(all.get(i).map(|x| x.start)).unwrap_or(u32::MAX)
    }
}

/// What the content-detected stage may do with what it finds (from `InputOptions`).
#[derive(Clone, Default)]
pub(crate) struct StageOptions {
    /// Pass ciphertext through: never crack, decrypt or refuse.
    pub(crate) raw: bool,
    /// Held AACS keys for a loose BD-TS file.
    pub(crate) keys: Option<crate::keys::KeyRing>,
    /// The run: its halt ends the crack scan, its stats count blanked units.
    pub(crate) ctx: crate::ctx::Ctx,
}

// Sectors per CSS crack-scan read.
const CRACK_BATCH: u16 = 8192;

// The blanked-unit count, shared with the stream that reports it as loss; logged once when
// the reader is dropped, so a damaged rip never reads as clean.
struct BlankTally(Blanked);

impl Drop for BlankTally {
    fn drop(&mut self) {
        let n = self.0.units();
        if n > 0 {
            tracing::warn!(target: "freemkv::decrypt", units = n, "{n} units of 6144 bytes lost: encrypted data blanked, or packs left scrambled");
        }
    }
}

/// Does the sector span `[lba, lba+count)` intersect any encrypted-content range?
/// `None` content (the mux reads title extents only) means "always content" so the
/// AACS unit-alignment gate stays enforced. When a content map IS set (whole-disc
/// readers), a span touching NO content range is clear filesystem/nav and must be
/// exempt from the alignment gate — it will pass through undecrypted.
fn span_touches_content(content: Option<&[(u32, u32)]>, lba: u32, count: u16) -> bool {
    content.is_none_or(|r| crate::decrypt::span_in_content_ranges(lba, count as u32, r))
}

/// What a [`DecryptingSectorSource`] decrypts with: the one input of its one constructor.
///
/// Built from [`DecryptKeys`] (CSS title keys, or none: clear or raw), from a
/// [`KeyRing`](crate::keys::KeyRing)'s view (its per-unit map and on-arrival proof), or as
/// the content-detected stage that reaches its verdict on the first read.
pub struct Keying(KeyingKind);

enum KeyingKind {
    Keys(DecryptKeys),
    Ring {
        keys: DecryptKeys,
        map: Arc<crate::decrypt::AacsKeyMap>,
        arrival: Option<crate::keys::Arrival>,
    },
    Detect(Box<StageOptions>),
}

impl From<DecryptKeys> for Keying {
    fn from(keys: DecryptKeys) -> Self {
        Keying(KeyingKind::Keys(keys))
    }
}

impl Keying {
    /// A key ring's view: `keys` decrypts each unit with its `map` key, and `arrival`
    /// proves the units of pieces the ring could not prove up front (KU §2.4).
    pub(crate) fn ring(
        keys: DecryptKeys,
        map: Arc<crate::decrypt::AacsKeyMap>,
        arrival: Option<crate::keys::Arrival>,
    ) -> Self {
        Keying(KeyingKind::Ring { keys, map, arrival })
    }

    /// The content-detected stage (every input but a disc, image or folder): the first read
    /// classifies the head and resolves once (D3). A PS is cracked, a BD-TS read through
    /// [`KeyRing::loose_file`](crate::keys::KeyRing::loose_file), else clear.
    pub(crate) fn detect(opts: StageOptions) -> Self {
        Keying(KeyingKind::Detect(Box::new(opts)))
    }
}

impl<S: SectorSource> DecryptingSectorSource<S> {
    /// Wrap `inner` as the decryption stage `keying` describes. AACS decrypts only through a
    /// key ring's map; an AACS source built from bare [`DecryptKeys`] fails loud on its
    /// first read of content, clear units included.
    pub fn new(inner: S, keying: impl Into<Keying>) -> Self {
        let mut s = Self {
            inner,
            keys: DecryptKeys::None,
            unit_base: None,
            content_ranges: None,
            key_map: None,
            arrival: None,
            blanked: BlankTally(Blanked::default()),
            ctx: None,
            detect: None,
            stale_cpi: false,
            slipped_to: None,
            watch_css: false,
            css_rest: None,
            css_scan_below: u64::MAX,
            css_cut_below: u64::MAX,
            css_seen: Default::default(),
            css_ahead: None,
            css_halt: None,
            watch_aacs: false,
            aacs_run: 0,
            aacs_nav: None,
            aacs_stray: false,
            aacs_told: false,
            refused: false,
            loose_hd: false,
            hd_extents: Arc::from(Vec::new()),
            hd_lead: None,
            hd_bad: None,
            hd_tmp: Vec::new(),
            css_titles: None,
        };
        match keying.into().0 {
            KeyingKind::Keys(keys) => s.keys = keys,
            KeyingKind::Ring { keys, map, arrival } => {
                s.keys = keys;
                s.key_map = Some(map);
                s.arrival = arrival.map(Box::new);
            }
            KeyingKind::Detect(opts) => {
                #[cfg(test)]
                super::stage::STAGES.with(|n| n.set(n.get() + 1));
                s.observe(&opts.ctx);
                s.detect = Some(opts);
            }
        }
        s
    }

    // A test's own map on an already-built reader (the tests outside `keys`).
    #[cfg(test)]
    pub(crate) fn keyed_for_test(mut self, map: Arc<crate::decrypt::AacsKeyMap>) -> Self {
        self.key_map = Some(map);
        self
    }

    /// Watch a title whose crack sample was clear: a scrambled pack is keyed, else blanked or
    /// refused as it proves ciphertext, else passed as it is.
    pub(crate) fn watch_title_css(
        &mut self,
        extents: &[crate::disc::Extent],
        batch: u16,
        halt: &crate::Halt,
    ) {
        self.watch_css = true;
        self.css_rest = Some((extents.to_vec(), batch, halt.clone()));
    }

    /// Report each blanked unit to `ctx` too: an `UnitBlanked` event and its loss counter.
    pub(crate) fn observe(&mut self, ctx: &crate::ctx::Ctx) {
        self.ctx = Some(ctx.clone());
    }

    pub(crate) fn with_disc_css(
        mut self,
        disc: &crate::Disc,
        halt: Option<&crate::Halt>,
    ) -> Result<Self> {
        if disc.keys_per_title()
            || disc.content_format == crate::disc::ContentFormat::DvdPs
            || matches!(self.keys, DecryptKeys::Css { .. })
        {
            let mut reads = crate::disc::ScanReads::new(&mut self.inner).with_halt(halt);
            let mounted = crate::udf::read_filesystem_sized(&mut reads, disc.capacity_sectors);
            let fs = match reads.verdict(mounted) {
                Ok(fs) => fs,
                // A sector stream without a filesystem still uses its existing CSS key.
                Err(crate::error::Error::UdfNotFilesystem) => return Ok(self),
                Err(e) => return Err(e),
            };
            let mut titles = crate::css::disc::DiscKeys::new(&fs, &mut self.inner, halt)?;
            titles.end_at(disc.capacity_sectors);
            let content = titles.content_ranges();
            if !content.is_empty() {
                self.content_ranges = Some(Arc::from(content));
            }
            self.css_halt = halt.cloned();
            self.css_titles = Some(titles);
        }
        Ok(self)
    }

    // Reach the verdict and install what it needs. On `Err` the stage stays undecided.
    fn resolve_detect(&mut self) -> Result<()> {
        use super::stage::{Kind, classify_sectors};
        let Some(opts) = self.detect.as_deref() else {
            return Ok(());
        };
        let cap = self.inner.capacity_sectors();
        let mut reads =
            crate::disc::ScanReads::new(&mut self.inner).with_halt(Some(&opts.ctx.halt));
        let head = detect_head(&mut reads, cap);
        let head = reads.verdict(head)?;
        match classify_sectors(&head) {
            Kind::Ps { mpeg2 } if !opts.raw => {
                self.loose_hd = head
                    .chunks(crate::consts::SECTOR_BYTES)
                    .any(crate::aacs::hddvd::has_cpi);
                // B2: an 11172-1 stream cannot be CSS; it is never cracked.
                if mpeg2 {
                    let whole = [crate::disc::Extent {
                        start_lba: 0,
                        sector_count: cap,
                    }];
                    let halt = Some(&opts.ctx.halt);
                    let cracked =
                        crate::css::crack_title_key(&mut self.inner, &whole, CRACK_BATCH, halt);
                    self.keys = match cracked {
                        Ok(keys) => keys,
                        // A verdict, not a fault: kept, so a retry does not scan again (D3).
                        Err(e) if crate::error::error_code(&e) == Some(E_CSS_KEY_MISSING) => {
                            if !self.loose_hd {
                                self.loose_hd = shows_hd(&mut self.inner, cap, &opts.ctx.halt)?;
                            }
                            self.detect = None;
                            self.refused = true;
                            return Err(self.no_key());
                        }
                        Err(e) => return Err(e.into()),
                    };
                }
                self.watch_css = !self.keys.is_encrypted();
            }
            Kind::BdTs if !opts.raw => {
                let set = crate::keys::KeyRing::loose_file(opts.keys.as_ref(), cap);
                self.keys = set.decrypt_keys();
                self.key_map = Some(set.key_map());
                self.arrival = set.arrival(set.title_stop()).map(Box::new);
                self.unit_base = Some(0);
                self.stale_cpi = true;
            }
            // Nothing seen that a key opens, yet a scrambled pack later is still refused.
            _ => self.watch_css = !opts.raw,
        }
        self.detect = None;
        Ok(())
    }

    /// Restrict AACS decryption to every stream file's extents (e.g.
    /// [`Disc::stream_content_ranges`](crate::Disc::stream_content_ranges),
    /// not the title-only [`Disc::encrypted_content_ranges`](crate::Disc::encrypted_content_ranges)).
    /// AACS units outside pass through untouched, never TS-sync checked. A CSS pack is
    /// descrambled by its own scramble flag, inside the ranges or not. Every reader built by
    /// `KeyRing::decrypting` sets this; a bare decorator reads everything.
    pub fn with_content_ranges(mut self, ranges: Arc<[(u32, u32)]>) -> Self {
        self.content_ranges = Some(ranges);
        self
    }

    /// The extents of the HD DVD EVOs recorded in several places ([`HdExtent::of_split_files`]).
    /// Every read must stay within one extent, as [`UnitAligned`](crate::whole_disc::UnitAligned)
    /// divides them.
    pub(crate) fn with_hd_extents(mut self, extents: Arc<[HdExtent]>) -> Self {
        self.hd_extents = extents;
        self
    }

    /// Replace the configured keys without unwrapping the decorator. Nothing in this crate
    /// does. Only the keys change: a key ring's map and on-arrival proof stay installed. For
    /// new construction prefer [`new`].
    ///
    /// [`new`]: Self::new
    pub fn set_keys(&mut self, keys: DecryptKeys) {
        self.keys = keys;
    }

    /// Drop the unit base: AACS content reads fail loud until
    /// [`set_unit_base`](SectorSource::set_unit_base) anchors the next one.
    pub fn clear_unit_base(&mut self) {
        self.unit_base = None;
    }

    /// Encrypted data this reader lost so far, in 6144-byte AACS units, rounded up (a pack is a
    /// third of one): AACS data and, in a DVD title read, CSS packs that no key opens, blanked
    /// (zero-filled) or left as they are where nothing can judge them; and, in a whole-disc read,
    /// CSS packs no key opens, left scrambled. The rip carries on past all of them.
    pub fn blanked_units(&self) -> u64 {
        self.blanked.0.units()
    }

    /// [`blanked_units`](Self::blanked_units) in bytes, not rounded.
    pub(crate) fn blanked_bytes(&self) -> u64 {
        self.blanked.0.bytes()
    }

    /// The shared blanked counter, for a stream that reports it after this reader moves.
    pub(crate) fn blanked_counter(&self) -> Blanked {
        self.blanked.0.clone()
    }

    /// Borrow the inner source. Useful for tests and for adapters
    /// that want to introspect the underlying drive / file without
    /// unwrapping the decorator.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Mutable borrow of the inner source.
    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// Consume the decorator and return the underlying source.
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: SectorSource> SectorSource for DecryptingSectorSource<S> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }

    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }
    fn random_access(&self) -> bool {
        self.inner.random_access()
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        // Bulk path: no Force Unit Access (the cache IS the streaming
        // throughput). FUA is a Pass-N recovery lever threaded through
        // `read_sectors_fua`.
        self.read_sectors_fua(lba, count, buf, recovery, false)
    }

    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        if self.refused {
            return Err(self.no_key());
        }
        if self.detect.is_some() {
            self.resolve_detect()?;
        }
        // Content-extent map (whole-disc readers): units outside the encrypted
        // extents are clear filesystem / nav and pass through untouched. Cheap Arc
        // bump; frees the &self borrow so we can decrypt against `&mut buf`.
        let content = self.content_ranges.clone();
        let content_ref = content.as_deref();

        // AACS units are 3-sector aligned on each file's grid; a content read with no
        // base, or off it, silently mis-decrypts, so reject loud before reading. Only
        // spans that TOUCH content are gated (UDF/nav passes through).
        if matches!(self.keys, DecryptKeys::Aacs { .. })
            && span_touches_content(content_ref, lba, count)
            && !self
                .unit_base
                .is_some_and(|b| crate::aacs::content::is_unit_aligned(lba, b))
        {
            tracing::warn!(target: "freemkv::decrypt", lba, base = ?self.unit_base, "AACS content read off the unit grid");
            return Err(crate::error::Error::DecryptFailed);
        }
        let read = self.inner.read_sectors_fua(lba, count, buf, recovery, fua);
        match &read {
            Err(e) if count == 1 && recovery && !crate::whole_disc::fatal(e) => {
                self.hd_bad = Some(lba);
            }
            Ok(_)
                if self
                    .hd_bad
                    .is_some_and(|b| b >= lba && b - lba < u32::from(count)) =>
            {
                self.hd_bad = None;
            }
            _ => {}
        }
        let n = read?;
        // A decrypt deferred beneath this reader runs first: every judgement below needs plaintext.
        super::deferred::settle(&mut buf[..n])?;
        self.judge_detected(lba, &mut buf[..n])?;
        // A loose file has no content ranges of its own, so none are overridden.
        let on_grid = if self.stale_cpi {
            let (ranges, off) = units_on_grid(lba, &buf[..n], self.slipped_to == Some(lba));
            let sectors = (n / crate::consts::SECTOR_BYTES) as u32;
            self.slipped_to = off.then(|| lba.saturating_add(sectors));
            ranges
        } else {
            None
        };
        let content = on_grid.clone().or(content);
        let content_ref = content.as_deref();
        if let Some(css) = self.css_titles.as_mut() {
            let (inner, halt) = (&mut self.inner, self.css_halt.as_ref());
            let mut scan = |rest: &[crate::disc::Extent]| {
                let batch = crate::css::disc::CRACK_BATCH_SECTORS;
                crate::css::crack_rest(&mut *inner, rest, batch, halt)
            };
            css.decrypt_scanning(lba, &mut buf[..n], &mut self.keys, &mut scan)?;
            let sealed = css.take_unopened();
            if sealed > 0 {
                self.count_blanked(lba, sealed);
            }
            return Ok(n);
        }

        // Read damage before any key sees the units: a damaged unit is blanked and counted,
        // never a key verdict (E7013 here, E7022 on arrival). "We rip bad discs."
        let before = match self.keys {
            DecryptKeys::Aacs { .. } => edges_live(&buf[..n]),
            _ => (false, false),
        };
        let damage = self.blank_damage(lba, &mut buf[..n], content_ref);
        let mut proven = 0;

        // KU §2.4: units of a piece left unproven are proven now, from the held keys only.
        if let (Some(arrival), DecryptKeys::Aacs { unit_keys, .. }) =
            (self.arrival.as_deref(), &self.keys)
        {
            let only = on_grid.as_deref();
            proven = arrival.process(&mut self.inner, lba, &mut buf[..n], unit_keys, only)?;
        }

        // Map path: keys were resolved up front, so each unit opens with its mapped key; only
        // forensic units are checked (`apply_aacs_map`). A resolver gap fails loud; units outside
        // the content extents pass through.
        if let Some(map) = self.key_map.clone()
            && matches!(
                self.keys,
                DecryptKeys::Aacs {
                    format: crate::disc::ContentFormat::MpegPs,
                    ..
                }
            )
        {
            let (lead, looked) = self.hd_lead(lba, &buf[..n])?;
            let mut stretch = HdStretch {
                inner: &mut self.inner,
                tmp: &mut self.hd_tmp,
                extents: &self.hd_extents,
                keyed: &|at| {
                    map.entry_for(at).is_some()
                        && content_ref
                            .is_none_or(|r| crate::decrypt::span_in_content_ranges(at, 1, r))
                },
                lba,
            };
            let run = crate::decrypt::decrypt_hddvd_packs_judged(
                &mut buf[..n],
                &self.keys,
                lba,
                &map,
                content_ref,
                lead,
                &mut |read, from, kt, cpi| stretch.outdates(read, from, kt, cpi),
            )?;
            let sectors = (n / crate::consts::SECTOR_BYTES) as u32;
            let known = looked || run.last.is_some();
            self.hd_lead = known.then(|| (lba.saturating_add(sectors), run.last));
            // HD DVD reads are not widened: no unit is shared with the next one.
            self.blanked.0.swap_tail(None);
            self.count_blanked(lba, (damage + proven) as u64 * UNIT_SECTORS);
            self.count_blanked(lba, run.blanked as u64);
            return Ok(n);
        }
        if let Some(map) = self.key_map.clone() {
            // Inside an armed prefetch buffer, the unit decrypt runs in the decrypt stage.
            let aacs = matches!(self.keys, DecryptKeys::Aacs { .. });
            let deferred = aacs
                && super::deferred::try_defer(&buf[..n], || super::deferred::Job {
                    lba,
                    keys: self.keys.clone(),
                    map: map.clone(),
                    content: content.clone(),
                    tally: self.tally(),
                });
            if deferred {
                self.settle_blanked(lba, before, &buf[..n], damage + proven);
                return Ok(n);
            }
            let blanked = crate::decrypt::decrypt_sectors_mapped_in_content(
                &mut buf[..n],
                &self.keys,
                lba,
                &map,
                content_ref,
            )?;
            self.settle_blanked(lba, before, &buf[..n], damage + proven + blanked);
            return Ok(n);
        }

        // No map installed: CSS self-descramble (by each sector's flag, not the content
        // extents) or clear pass-through. Mapless AACS here is a bug and fails loud.
        let sealed = match &mut self.keys {
            DecryptKeys::Css { title_key } => {
                crate::css::descramble_checked(&mut buf[..n], title_key, false)?
            }
            keys => {
                decrypt_sectors(&mut buf[..n], keys, 0)?;
                0
            }
        };
        if sealed > 0 {
            tracing::warn!(target: "freemkv::css", lba, packs = sealed, "css: the title's key does not open these packs: blanked and counted, the rip carries on");
            self.count_blanked(lba, sealed);
        }
        self.settle_blanked(lba, before, &buf[..n], damage + proven);
        Ok(n)
    }

    fn set_speed(&mut self, kbs: u16) {
        self.inner.set_speed(kbs)
    }

    fn set_unit_base(&mut self, lba: u32) {
        self.unit_base = Some(lba);
    }
}

type Ranges = Arc<[(u32, u32)]>;

// A loose file: the units on the grid, as content ranges, when a byte slip put others off it
// (clear TS, passed as read), else `None`; and whether the read ends off it. A partial unit goes
// by the one before it, `after_slip` at the start.
fn units_on_grid(lba: u32, buf: &[u8], after_slip: bool) -> (Option<Ranges>, bool) {
    use super::stage::{clear_ts, slipped_ts};
    use crate::aacs::content::{ALIGNED_UNIT_LEN, ALIGNED_UNIT_SECTORS};
    // The last packet holds data but no sync where the grid has one.
    let ends_off = |u: &[u8]| {
        u.len() == ALIGNED_UNIT_LEN && {
            let last = &u[ALIGNED_UNIT_LEN - BD_SOURCE_PACKET_BYTES..];
            last[4] != 0x47 && last.iter().any(|&b| b != 0)
        }
    };
    let (mut off, mut any, mut on_grid) = (after_slip, false, Vec::new());
    for (i, u) in buf.chunks(ALIGNED_UNIT_LEN).enumerate() {
        let clear = clear_ts(u);
        // An encrypted unit's head keeps its sync: such a tail is on the grid.
        let tail = off && u.len() < ALIGNED_UNIT_LEN && u.get(4) != Some(&0x47);
        let here = !clear && (slipped_ts(u) || tail);
        any |= here;
        if !here {
            let at = lba.saturating_add(i as u32 * ALIGNED_UNIT_SECTORS);
            on_grid.push((at, ALIGNED_UNIT_SECTORS));
        }
        // A slip past a unit's middle leaves it clear, and what follows it off the grid.
        off = here || (clear && ends_off(u));
    }
    (any.then(|| on_grid.into()), off)
}

// Whether the first and the last whole unit of `buf` hold data.
fn edges_live(buf: &[u8]) -> (bool, bool) {
    let ul = crate::aacs::content::ALIGNED_UNIT_LEN;
    let units = buf.chunks_exact(ul);
    let last = units
        .clone()
        .next_back()
        .filter(|_| buf.len().is_multiple_of(ul));
    let data = |u: Option<&[u8]>| u.is_some_and(|u| u.iter().any(|&x| x != 0));
    (data(units.clone().next()), data(last))
}

// Zero the packs of `buf` marked scrambled that fail a structure check, and with `proven` those
// nothing judges too. Returns how many. A pack that reads as plain carries stray bits and stays.
fn blank_sealed(buf: &mut [u8], proven: bool) -> u64 {
    use crate::css::verify::{Verdict, raw_verdict};
    let mut blanked = 0;
    for pack in buf.as_chunks_mut::<{ crate::consts::SECTOR_BYTES }>().0 {
        if crate::css::scrambled_at(pack).is_none() {
            continue;
        }
        let blank = match raw_verdict([&pack[..]]) {
            Verdict::Fail => true,
            Verdict::Inconclusive => proven,
            Verdict::Pass => false,
        };
        if blank {
            pack.fill(0);
            blanked += 1;
        }
    }
    blanked
}

// The verdict's head: `HEAD_SECTORS` from the first written sector on the AACS unit grid, so
// a zero-filled bad-read start hides nothing. Blank sectors are skipped up to the crack budget.
fn detect_head(inner: &mut impl SectorSource, cap: u32) -> Result<Vec<u8>> {
    use super::stage::HEAD_SECTORS;
    const UNIT: u32 = crate::aacs::content::ALIGNED_UNIT_SECTORS;
    let mut at = 0;
    loop {
        let head = read_head_at(inner, at, cap)?;
        let blank = head
            .chunks(crate::consts::SECTOR_BYTES)
            .take_while(|s| s.iter().all(|&b| b == 0))
            .count() as u32;
        let full = HEAD_SECTORS as usize * crate::consts::SECTOR_BYTES;
        if (blank as usize) * crate::consts::SECTOR_BYTES < head.len() {
            let start = (at + blank) / UNIT * UNIT;
            return match start == at {
                true => Ok(head),
                false => read_head_at(inner, start, cap),
            };
        }
        if head.len() < full || at + HEAD_SECTORS >= crate::css::MAX_TRIES {
            return Ok(head);
        }
        at += HEAD_SECTORS;
    }
}

// Whether an HD DVD's NV_PCK lies in the first `HD_LOOKBACK_SECTORS` of a loose file, past the
// head already read. What cannot be read says nothing; a Stop or a dead source is an `Err`.
fn shows_hd(inner: &mut impl SectorSource, cap: u32, halt: &crate::Halt) -> Result<bool> {
    let end = cap.min(HD_LOOKBACK_SECTORS);
    let mut lba = super::stage::HEAD_SECTORS;
    while lba < end {
        halt.check()?;
        match read_head_at(inner, lba, end) {
            Ok(head) => {
                let mut packs = head.chunks(crate::consts::SECTOR_BYTES);
                if packs.any(crate::aacs::hddvd::has_cpi) {
                    return Ok(true);
                }
            }
            Err(e) if crate::keys::evidence::fatal_read_of(&*inner, &e) => return Err(e),
            Err(_) => {}
        }
        lba += super::stage::HEAD_SECTORS;
    }
    Ok(false)
}

// Reads the packs from a hole to the next NV_PCK, wherever they lie from the read at `lba`.
struct HdStretch<'a, S> {
    inner: &'a mut S,
    tmp: &'a mut Vec<u8>,
    extents: &'a [HdExtent],
    // Whether the sector at an LBA is keyed content.
    keyed: &'a dyn Fn(u32) -> bool,
    lba: u32,
}

impl<S: SectorSource> HdStretch<'_, S> {
    // The end of the extent of its file that `lba` lies in, inside the source.
    fn extent_end(&self, lba: u32) -> u32 {
        let end = HdExtent::ceiling(self.extents, lba);
        match self.inner.capacity_sectors() {
            0 => end,
            cap => cap.min(end),
        }
    }

    /// Whether the packs from `from` on show that `cpi`, from before the hole, is not theirs: at
    /// least `HD_STALE_FAILURES` fail their payload check under it and none passes. `read` holds
    /// the sectors at `lba`; others are read. The whole stretch counts, whatever `read` covers,
    /// on into the next extent of a split file.
    fn outdates(
        &mut self,
        read: &[u8],
        from: u32,
        title_key: &[u8; 16],
        cpi: &crate::aacs::hddvd::Cpi,
    ) -> Result<bool> {
        let Some(failed) = self.failures(read, from, title_key, cpi)? else {
            return Ok(false);
        };
        if failed < HD_STALE_FAILURES {
            tracing::warn!(target: "freemkv::decrypt", lba = from, failed, "HD DVD packs after a hole: too few can be checked to tell whether the CPI before it still holds; those nothing can check are decrypted with it and may be garbage");
        }
        Ok(failed >= HD_STALE_FAILURES)
    }

    // How many packs of the stretch from `from` on fail their payload check under `cpi`; `None`
    // when one passes, which shows that the CPI holds.
    fn failures(
        &mut self,
        read: &[u8],
        from: u32,
        title_key: &[u8; 16],
        cpi: &crate::aacs::hddvd::Cpi,
    ) -> Result<Option<u32>> {
        use crate::aacs::hddvd::{PackKind, classify, decrypt_pack, is_hole, payload_check};
        use crate::consts::SECTOR_BYTES;
        let held = (read.len() / SECTOR_BYTES) as u32;
        let mut end = self.extent_end(from);
        let (mut at, mut left, mut failed) = (from, HD_JUDGE_SECTORS, 0);
        while left > 0 {
            if at >= end {
                let Some(next) = HdExtent::following(self.extents, end) else {
                    break;
                };
                (at, end) = (next, self.extent_end(next));
                if at >= end {
                    break;
                }
            }
            let mut n = left.min(end - at);
            let packs = if (self.lba..self.lba.saturating_add(held)).contains(&at) {
                let skip = at - self.lba;
                n = n.min(held - skip);
                &read[skip as usize * SECTOR_BYTES..(skip + n) as usize * SECTOR_BYTES]
            } else {
                n = n.min(HD_SIDE_SECTORS);
                if at < self.lba {
                    n = n.min(self.lba - at);
                }
                self.tmp.resize(HD_SIDE_SECTORS as usize * SECTOR_BYTES, 0);
                let tmp = &mut self.tmp[..n as usize * SECTOR_BYTES];
                match self.inner.read_sectors(at, n as u16, tmp, false) {
                    Ok(got) if got >= tmp.len() => {}
                    Ok(_) => break,
                    Err(e) => {
                        crate::keys::evidence::side_read_failed(self.inner, self.lba, e)?;
                        break;
                    }
                }
                &self.tmp[..n as usize * SECTOR_BYTES]
            };
            for (i, pack) in packs.as_chunks::<SECTOR_BYTES>().0.iter().enumerate() {
                match classify(pack) {
                    _ if !(self.keyed)(at + i as u32) => return Ok(Some(failed)),
                    PackKind::Nav(_) => return Ok(Some(failed)),
                    // Another hole: another NV_PCK may have been in it.
                    PackKind::Clear if is_hole(pack) => return Ok(Some(failed)),
                    PackKind::Scrambled => {}
                    PackKind::Clear | PackKind::Highlight => continue,
                }
                let mut plain = *pack;
                decrypt_pack(&mut plain, title_key, cpi);
                match payload_check(&plain) {
                    Some(true) => return Ok(None),
                    Some(false) => failed += 1,
                    None => {}
                }
            }
            at += n;
            left -= n;
        }
        Ok(Some(failed))
    }
}

// Up to `HEAD_SECTORS` sectors at `lba`, fewer at the end of the source.
fn read_head_at(inner: &mut impl SectorSource, lba: u32, cap: u32) -> Result<Vec<u8>> {
    let n = cap.saturating_sub(lba).min(super::stage::HEAD_SECTORS);
    let mut head = vec![0u8; n as usize * crate::consts::SECTOR_BYTES];
    let got = match n {
        0 => 0,
        n => inner.read_sectors(lba, n as u16, &mut head, false)?,
    };
    head.truncate(got);
    Ok(head)
}

impl<S: SectorSource> DecryptingSectorSource<S> {
    // The content-detected stage's per-read rules, before any key sees the bytes: a stale CPI
    // flag on clear TS is cleared (KS-5: "00₂ if the data is not encrypted"). In a keyless PS a
    // scrambled pack is keyed, else blanked or refused (a loose file: refused unless clear).
    fn judge_detected(&mut self, lba: u32, buf: &mut [u8]) -> Result<()> {
        use crate::aacs::content::{ALIGNED_UNIT_LEN, aacs_unit_seed_encrypted};
        if self.stale_cpi {
            let ts = crate::disc::ContentFormat::BdTs;
            for unit in buf.chunks_mut(ALIGNED_UNIT_LEN) {
                if aacs_unit_seed_encrypted(unit, ts) && super::stage::clear_ts(unit) {
                    // Past a byte slip only a slot with its sync in place has a header here.
                    for p in unit.chunks_mut(BD_SOURCE_PACKET_BYTES) {
                        if p.get(4) == Some(&0x47) {
                            p[0] &= 0x3F;
                        }
                    }
                }
            }
        }
        // A loose file's NV_PCK past its head: the packs after it need an AACS key.
        if self.watch_css && self.css_rest.is_none() && !self.loose_hd {
            self.loose_hd = buf
                .chunks(crate::consts::SECTOR_BYTES)
                .any(crate::aacs::hddvd::has_cpi);
        }
        if self.watch_css
            && let Some(i) = buf
                .chunks(crate::consts::SECTOR_BYTES)
                .position(|c| crate::css::scrambled_at(c).is_some())
        {
            use crate::css::verify::{Verdict, opens_most};
            let marks = crate::css::verify::Marks::of(buf);
            let raw = marks.verdict();
            let Some((extents, batch, halt)) = self.css_rest.clone() else {
                // A loose file: clear packs with stray bits pass, anything else is refused.
                if raw == Verdict::Pass {
                    return Ok(());
                }
                return Err(self.no_key());
            };
            let mut key = if marks.proven_plain() {
                None
            } else {
                let ahead = self
                    .css_ahead
                    .filter(|k| raw != Verdict::Pass && opens_most(k, buf));
                crate::css::crack_buffer(buf).flatten().or(ahead)
            };
            let rest = crate::css::extents_from(&extents, lba.saturating_add(i as u32));
            let left: u64 = rest.iter().map(|e| u64::from(e.sector_count)).sum();
            let wait = match raw {
                Verdict::Fail => self.css_cut_below,
                _ => self.css_scan_below,
            };
            let scan = key.is_none() && raw != Verdict::Pass && left <= wait;
            let mut looked = false;
            if scan {
                let got = crate::css::crack_rest(&mut self.inner, &rest, batch, Some(&halt))?;
                looked = got.looked;
                key = got.key.filter(|k| opens_most(k, buf));
                // A damaged pack must not cost the packs after it their key.
                self.css_ahead = got.key.filter(|_| key.is_none());
                // The next scan waits until the read is past the sectors this one may have tried.
                let below = left.saturating_sub(u64::from(crate::css::MAX_TRIES));
                self.css_scan_below = below;
                if raw == Verdict::Fail || !looked {
                    self.css_cut_below = below;
                }
                self.css_seen = got.marks;
            }
            match key {
                Some(title_key) => {
                    self.watch_css = false;
                    self.css_rest = None;
                    self.keys = DecryptKeys::Css { title_key };
                }
                // The rest of the title is ciphertext, and no key was found in it.
                None if raw == Verdict::Fail
                    && looked
                    && self.css_ahead.is_none()
                    && self.css_seen.proven_cipher() =>
                {
                    self.refused = true;
                    return Err(crate::error::Error::CssKeyMissing);
                }
                None => {
                    let proven = marks.proven_cipher() || self.css_seen.proven_cipher();
                    let blanked = blank_sealed(buf, proven);
                    // Among ciphertext, a pack nothing judges is no stray bit: it counts too.
                    let lost = if marks.mostly_cipher() || self.css_seen.mostly_cipher() {
                        marks.sealed()
                    } else {
                        blanked
                    };
                    self.count_blanked(lba, lost);
                    if scan && lost > 0 {
                        tracing::warn!(target: "freemkv::css", lba, looked, blanked, left = lost - blanked, "css: no key found opens these scrambled packs; they are counted as lost, and blanked where a check shows they are ciphertext");
                    } else if scan {
                        tracing::warn!(target: "freemkv::css", lba, looked, "css: a pack is marked scrambled, but no key was found for it and nothing shows it is; passed as it is");
                    }
                }
            }
        }
        if self.watch_aacs {
            use crate::aacs::hddvd::{PackKind, classify, is_hole, payload_check};
            const SECTOR: usize = crate::consts::SECTOR_BYTES;
            let (mut tested, mut plain, mut cipher) = (0usize, false, Vec::new());
            // Marked packs no check applies to, and whether the NV_PCK before them names a key.
            let mut unjudged: Vec<(usize, bool)> = Vec::new();
            let mut keyed = self.aacs_nav.is_some_and(|(next, k)| next == lba && k);
            for (i, p) in buf.chunks(SECTOR).enumerate() {
                let kind = classify(p);
                match kind {
                    PackKind::Nav(cpi) => {
                        keyed = cpi.is_some_and(|c| matches!(c.key_vf(), 0b01 | 0b10));
                    }
                    // It may have been an NV_PCK.
                    _ if is_hole(p) => keyed = false,
                    _ => {}
                }
                let Some(clear) = payload_check(p) else {
                    if kind == PackKind::Scrambled {
                        unjudged.push((i, keyed));
                    }
                    continue;
                };
                tested += 1;
                match kind {
                    PackKind::Scrambled if !clear => cipher.push(i),
                    // Never encrypted, or encrypted without a flag: no word on the packs around it.
                    PackKind::Nav(_) | PackKind::Highlight => {}
                    _ => {
                        plain = true;
                        self.aacs_stray |= kind == PackKind::Scrambled;
                    }
                }
            }
            self.aacs_run = match plain {
                true => 0,
                false => self.aacs_run.saturating_add(cipher.len()),
            };
            // A flag alone may be stale and one bad pack may be damage; most of a read, or a run
            // of them over single-sector reads, is neither.
            if (cipher.len() >= 2 && cipher.len() * 2 > tested) || self.aacs_run >= AACS_RUN {
                return Err(crate::error::Error::NoDiscKey {
                    disc_hash: String::new(),
                });
            }
            let sectors = (buf.len() / SECTOR) as u32;
            self.aacs_nav = Some((lba.saturating_add(sectors), keyed));
            // Among ciphertext a marked pack nothing judges is lost too; where a mark was stale
            // it may be plain.
            let among = (self.aacs_run > 0 || !cipher.is_empty()) && !self.aacs_stray;
            let (lost, passed) = match among {
                true => (unjudged.len(), 0),
                false => (0, unjudged.len()),
            };
            let sealed = unjudged.iter().filter(|u| among && u.1).map(|u| u.0);
            for i in cipher.iter().copied().chain(sealed) {
                buf[i * SECTOR..(i + 1) * SECTOR].fill(0);
            }
            if !cipher.is_empty() {
                tracing::warn!(target: "freemkv::decrypt", lba, packs = cipher.len(), unjudged = lost, "packs marked scrambled fail their check and there is no key: blanked and counted");
            } else if (lost > 0 || passed > 0) && !self.aacs_told {
                self.aacs_told = true;
                tracing::warn!(target: "freemkv::decrypt", lba, lost, passed, "packs marked scrambled that nothing can check, and there is no key: counted as lost beside ciphertext, else passed as they are");
            }
            if cipher.len() + lost > 0 {
                self.count_blanked(lba, (cipher.len() + lost) as u64);
            }
        }
        Ok(())
    }

    // The refusal of a loose file's scrambled packs: E7022 in an HD DVD's, else E7023.
    fn no_key(&self) -> crate::error::Error {
        match self.loose_hd {
            true => crate::error::Error::NoDiscKey {
                disc_hash: String::new(),
            },
            false => crate::error::Error::CssKeyMissing,
        }
    }

    // Watch an HD DVD title read with no key: lone ciphertext packs are blanked and counted, a read
    // or a run of reads full of them is refused (E7022).
    pub(crate) fn refuse_aacs_packs(&mut self) {
        self.watch_aacs = true;
    }

    // Blank the damaged AACS units of a read at `lba` (see `decrypt::blank_damaged_units`):
    // judged are content units the map keys or arrival covers. Counted by `settle_blanked`.
    fn blank_damage(&self, lba: u32, buf: &mut [u8], content: Option<&[(u32, u32)]>) -> usize {
        let DecryptKeys::Aacs { format, .. } = self.keys else {
            return 0;
        };
        let (map, arrival) = (self.key_map.as_deref(), self.arrival.as_deref());
        let covered = |at: u32| {
            content.is_none_or(|r| crate::decrypt::span_in_content_ranges(at, 1, r))
                && (map.is_some_and(|m| m.entry_for(at).is_some())
                    || arrival.is_some_and(|a| a.covers(at)))
        };
        let cap = self.inner.capacity_sectors();
        let end = lba as u64 + buf.len().div_ceil(crate::consts::SECTOR_BYTES) as u64;
        let at_end = cap != 0 && end >= cap as u64;
        crate::decrypt::blank_damaged_units(buf, lba, format, &covered, at_end)
    }

    // Count the `units` a read at `lba` blanked; `before` is `edges_live` of `buf` as it was
    // read. A read may end with the very unit the next one starts with: that unit counts once.
    fn settle_blanked(&mut self, lba: u32, before: (bool, bool), buf: &[u8], units: usize) {
        let after = edges_live(buf);
        let (first, last) = (before.0 && !after.0, before.1 && !after.1);
        let sectors = (buf.len() / crate::consts::SECTOR_BYTES) as u32;
        let unit = crate::aacs::content::ALIGNED_UNIT_SECTORS;
        // The next read may widen onto the unit that ends this one.
        let prev = self
            .blanked
            .0
            .swap_tail(last.then(|| lba.saturating_add(sectors - unit)));
        let seen = usize::from(first && prev == Some(lba));
        self.count_blanked(lba, units.saturating_sub(seen) as u64 * UNIT_SECTORS);
    }

    /// What the last NV_PCK before a read at `lba`, in file order, says: carried from the read it
    /// continues, else from the nearest one before it. An EVO's later extent follows the end of
    /// the one before. `None` when no pack before the read's first NV_PCK needs a key, or when
    /// none is found; the flag tells them apart: whether anyone looked. `Err` for a Stop or a
    /// dead source only.
    fn hd_lead(&mut self, lba: u32, buf: &[u8]) -> Result<(Option<HdLead>, bool)> {
        use crate::aacs::hddvd::{PackKind, classify, is_hole};
        use crate::consts::SECTOR_BYTES;
        let before = HdExtent::starting_at(&self.hd_extents, lba).and_then(|x| x.prev_end);
        if let Some((next, lead)) = self.hd_lead
            && next == before.unwrap_or(lba)
        {
            return Ok((lead, true));
        }
        let wanted = buf
            .as_chunks::<SECTOR_BYTES>()
            .0
            .iter()
            .map(|p| classify(p))
            .take_while(|k| !matches!(k, PackKind::Nav(_)))
            .any(|k| matches!(k, PackKind::Scrambled | PackKind::Highlight));
        if !wanted {
            return Ok((None, false));
        }
        let (mut end, mut left, mut step) = (lba, HD_LOOKBACK_SECTORS, HD_SIDE_SECTORS);
        // Whether a hole was passed, and the first pack after the nearest one.
        let (mut hole, mut from) = (false, lba);
        // `end` was reached going back; it is not the end of an extent just entered.
        let mut arrived = true;
        self.hd_tmp
            .resize(HD_SIDE_SECTORS as usize * SECTOR_BYTES, 0);
        while left > 0 {
            if std::mem::take(&mut arrived)
                && let Some(x) = HdExtent::starting_at(&self.hd_extents, end)
            {
                match x.prev_end {
                    Some(prev) => end = prev,
                    // The file starts here: its NV_PCK was in the hole.
                    None if hole => break,
                    None => {}
                }
            }
            // Nothing is known across a bad sector, so one that just failed is not read again.
            let reach = match self.hd_bad {
                Some(bad) if bad < end => end - bad - 1,
                _ => u32::MAX,
            };
            let n = step
                .min(left)
                .min(end - HdExtent::floor(&self.hd_extents, end))
                .min(reach);
            if n == 0 {
                break;
            }
            let tmp = &mut self.hd_tmp[..n as usize * SECTOR_BYTES];
            match self.inner.read_sectors(end - n, n as u16, tmp, false) {
                Ok(got) if got >= tmp.len() => {}
                read => {
                    if let Err(e) = read {
                        crate::keys::evidence::side_read_failed(&mut self.inner, lba, e)?;
                    }
                    // Damage in this step: go on from the nearest sector in growing steps, so
                    // that it hides no NV_PCK after it. Nothing is known across a bad sector.
                    if n == 1 {
                        break;
                    }
                    step = 1;
                    continue;
                }
            }
            for (i, pack) in tmp.as_chunks::<SECTOR_BYTES>().0.iter().enumerate().rev() {
                if let PackKind::Nav(cpi) = classify(pack) {
                    let trust = match hole {
                        true => HdTrust::Doubt(Some(from)),
                        false => HdTrust::Sure,
                    };
                    return Ok((Some(HdLead { cpi, trust }), true));
                }
                hole |= is_hole(pack);
                if !hole {
                    from = end - n + i as u32;
                }
            }
            end -= n;
            left -= n;
            arrived = true;
            step = (step * 2).min(HD_SIDE_SECTORS);
        }
        tracing::warn!(target: "freemkv::decrypt", lba, "no NV_PCK found before an HD DVD read");
        Ok((None, true))
    }

    fn count_blanked(&self, lba: u32, sectors: u64) {
        super::deferred::count_blanked(&self.blanked.0, self.ctx.as_ref(), lba, sectors);
    }

    // Where a deferred unit decrypt counts what it blanks: this reader's tally and run.
    pub(crate) fn tally(&self) -> super::deferred::Tally {
        super::deferred::Tally {
            blanked: self.blanked.0.clone(),
            ctx: self.ctx.clone(),
        }
    }
}

#[cfg(test)]
#[path = "decrypting_tests.rs"]
mod tests;
