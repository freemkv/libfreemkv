//! BD-J jar utilities: common scaffolding for parsers that read
//! `/BDMV/JAR/*.jar`.
//!
//! Composes with [`class_reader`](super::class_reader) for structured
//! `.class` access. Used by `dbp` (string-pool scan via constant pool),
//! `deluxe` (bytecode pattern matching), `fox` (framework detection only)
//! and `bdj_feature` (embedded manifests and playlist locators), so none
//! of them repeats the zip-archive boilerplate.

use super::class_reader::ClassFile;
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::rc::Rc;
use std::sync::Arc;
use zip::ZipArchive;

// Cap on bytes read from one `.class` entry — the jar's declared size is attacker-controlled,
// so the buffer grows incrementally instead of pre-sizing.
const MAX_CLASS_BYTES: u64 = 64 * 1024 * 1024;

/// Cap on total bytes one label parse inflates, shared by every sweep over every jar: the
/// per-entry cap alone lets hostile high-ratio entries drive unbounded inflation.
pub(crate) const PARSE_INFLATE_BUDGET: u64 = 128 * 1024 * 1024;

/// A jar's bytes, shared: every parser that opens the jar during one scan reads the same
/// buffer (see [`with_jar_cache`]).
#[derive(Clone)]
pub struct SharedBytes(Arc<Vec<u8>>);

impl From<Vec<u8>> for SharedBytes {
    fn from(v: Vec<u8>) -> Self {
        SharedBytes(Arc::new(v))
    }
}

impl AsRef<[u8]> for SharedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// In-memory zip archive over a jar read from UDF. Cloning shares the bytes; callers pass it
/// to [`has_path_prefix`] and the class sweeps.
#[cfg(test)]
pub type Jar = ZipArchive<Cursor<SharedBytes>>;

// Cap on the bytes the per-scan jar cache holds; a jar past it is read per use, as before.
const MAX_CACHED_JAR_BYTES: usize = 128 * 1024 * 1024;

// Cap on the jar bytes one scan reads from disc: real discs hold far less.
const MAX_JAR_READ_BYTES: u64 = 1 << 30;

// Cap on what one scan reads from jars to open them, cached ones too: each jar is opened a few
// times, and the search for its directory can read it twice.
const MAX_SCAN_OPEN_BYTES: u64 = if cfg!(test) {
    128 << 20
} else {
    8 * MAX_JAR_READ_BYTES
};

// The package prefixes of the frameworks whose labels are read from jars.
pub(super) const DBP_PREFIX: &str = "com/dbp/";
pub(super) const DELUXE_PREFIX: &str = "com/bydeluxe/";
pub(super) const FOX_PREFIX: &str = "com/foxbd/";
// What a scan keeps per opened jar: a detector's prefix must be listed here.
const FRAMEWORKS: [&str; 3] = [DBP_PREFIX, DELUXE_PREFIX, FOX_PREFIX];

struct JarCache {
    jars: std::collections::HashMap<String, SharedBytes>,
    bytes: usize,
    // Jar bytes this scan may still read from disc, and whether that has run out.
    reads_left: u64,
    spent: bool,
    // Per jar already opened: which of `FRAMEWORKS` it holds.
    frameworks: std::collections::HashMap<String, [bool; FRAMEWORKS.len()]>,
    // Bytes this scan may still read to open jars.
    opens_left: u64,
    // Jars that were read whole and could not be opened.
    unopenable: HashSet<String>,
    // A loose manifest that may name the feature could not be read.
    manifest_lost: bool,
}

impl Default for JarCache {
    fn default() -> Self {
        JarCache {
            jars: Default::default(),
            bytes: 0,
            reads_left: MAX_JAR_READ_BYTES,
            spent: false,
            frameworks: Default::default(),
            opens_left: MAX_SCAN_OPEN_BYTES,
            unopenable: Default::default(),
            manifest_lost: false,
        }
    }
}

thread_local! {
    // The active per-scan jar cache, set only inside `with_jar_cache`.
    static JAR_CACHE: RefCell<Option<JarCache>> = const { RefCell::new(None) };
}

/// Run `f` with a per-scan jar cache: inside it each top-level jar is read from disc once,
/// however many detectors and parsers open it.
/// Reentrant: a nested call shares the outer cache. A failed read is not cached.
pub(crate) fn with_jar_cache<R>(f: impl FnOnce() -> R) -> R {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            if self.0 {
                JAR_CACHE.with(|c| *c.borrow_mut() = None);
            }
        }
    }
    let outer = JAR_CACHE.with(|c| {
        let mut c = c.borrow_mut();
        let fresh = c.is_none();
        if fresh {
            *c = Some(JarCache::default());
        }
        fresh
    });
    let _reset = Reset(outer);
    f()
}

pub(super) fn note_manifest_lost() {
    JAR_CACHE.with(|c| {
        if let Some(cache) = c.borrow_mut().as_mut() {
            cache.manifest_lost = true;
        }
    })
}

pub(super) fn manifest_lost() -> bool {
    JAR_CACHE.with(|c| c.borrow().as_ref().is_some_and(|cache| cache.manifest_lost))
}

// What this scan may still read to open jars; no limit outside a scan.
fn opens_left() -> u64 {
    JAR_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .map_or(u64::MAX, |cache| cache.opens_left)
    })
}

fn charge_open(n: u64) {
    JAR_CACHE.with(|c| {
        if let Some(cache) = c.borrow_mut().as_mut()
            && cache.opens_left > 0
        {
            cache.opens_left = cache.opens_left.saturating_sub(n);
            if cache.opens_left == 0 {
                tracing::warn!(
                    "jar: too much read to open jars; the remaining ones are not searched for labels"
                );
            }
        }
    })
}

fn unopenable(name: &str) -> bool {
    JAR_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .is_some_and(|cache| cache.unopenable.contains(name))
    })
}

fn keep_unopenable(name: &str) {
    JAR_CACHE.with(|c| {
        if let Some(cache) = c.borrow_mut().as_mut() {
            cache.unopenable.insert(name.to_string());
        }
    })
}

// Whether the scan's read budget has run out.
fn read_budget_spent() -> bool {
    JAR_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .is_some_and(|cache| cache.spent || cache.opens_left == 0)
    })
}

// Charge `n` bytes of disc reads to the scan's budget; false once it is spent.
fn charge_read(n: u64) -> bool {
    JAR_CACHE.with(|c| {
        let mut c = c.borrow_mut();
        let Some(cache) = c.as_mut() else { return true };
        if let Some(left) = cache.reads_left.checked_sub(n) {
            cache.reads_left = left;
            return true;
        }
        if !cache.spent {
            cache.spent = true;
            tracing::warn!(
                "jar: read budget spent; the remaining jars are not searched for labels"
            );
        }
        false
    })
}

// How many archives `open_zip` has parsed on this thread.
#[cfg(test)]
thread_local! {
    static ZIPS_PARSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// A jar's bytes. While `left` holds a number, that many may still be read.
struct Metered<R> {
    source: R,
    left: Rc<Cell<Option<u64>>>,
    // Extra field bytes the directory headers read so far state. `None`: not counted.
    extra: Option<Rc<Cell<usize>>>,
    // The end of the last read: a header can span two.
    carry: Vec<u8>,
}

impl<R: Read> Read for Metered<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let Some(left) = self.left.get() else {
            return self.source.read(out);
        };
        if left == 0 {
            return Err(std::io::ErrorKind::Other.into());
        }
        // It stays over, so a fallback to an earlier end record fails too.
        let over = |e: &Rc<Cell<usize>>| e.get() > MAX_JAR_EXTRA_BYTES;
        if self.extra.as_ref().is_some_and(over) {
            return Err(std::io::ErrorKind::Other.into());
        }
        let room = usize::try_from(left).map_or(out.len(), |left| left.min(out.len()));
        let n = self.source.read(&mut out[..room])?;
        self.left.set(Some(left.saturating_sub(n as u64)));
        if let Some(extra) = &self.extra {
            self.carry.extend_from_slice(&out[..n]);
            for at in memchr::memmem::find_iter(&self.carry, CDFH_SIG) {
                if let Some(&[lo, hi]) = self.carry.get(at + 30..at + 32) {
                    let len = usize::from(u16::from_le_bytes([lo, hi]));
                    extra.set(extra.get().saturating_add(len));
                }
            }
            // A header counted once cannot be counted again: its 32 bytes no longer fit.
            let done = self.carry.len().saturating_sub(31);
            self.carry.drain(..done);
        }
        Ok(n)
    }
}

impl<R: Seek> Seek for Metered<R> {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.carry.clear();
        self.source.seek(to)
    }
}

fn open_zip<'a, R: Read + Seek + 'a>(mut source: R) -> Option<DiscJar<'a>> {
    #[cfg(test)]
    ZIPS_PARSED.with(|n| n.set(n.get() + 1));
    // To find the directory the zip reader searches the file once for each of two signatures.
    let len = source.seek(SeekFrom::End(0)).ok()?;
    open_within(source, zip::read::Config::default(), len.saturating_mul(2))
}

// Opens a jar, reading at most `search` bytes and `MAX_OPEN_READ_BYTES`. Once open, its entries
// are read without this limit.
fn open_within<'a, R: Read + Seek + 'a>(
    source: R,
    config: zip::read::Config,
    search: u64,
) -> Option<DiscJar<'a>> {
    let cap = search.saturating_add(MAX_OPEN_READ_BYTES).min(opens_left());
    if cap == 0 {
        return None;
    }
    let left = Rc::new(Cell::new(Some(cap)));
    // Only the open in place counts here: a jar read whole is checked by `load_jar`.
    let extra = (search == 0).then(|| Rc::new(Cell::new(0usize)));
    let source: Box<dyn ReadSeek + 'a> = Box::new(Metered {
        source,
        left: left.clone(),
        extra: extra.clone(),
        carry: Vec::new(),
    });
    let jar = ZipArchive::with_config(config, source).ok();
    if jar.is_none() && extra.is_some_and(|e| e.get() > MAX_JAR_EXTRA_BYTES) {
        tracing::warn!("jar: too many extra fields; not opened");
    }
    if jar.is_none() && left.get() == Some(0) {
        tracing::warn!("jar: its directory costs too much to read; not opened");
    }
    charge_open(cap - left.get().unwrap_or(0));
    left.set(None);
    jar
}

// The whole jar of `entry` in `/BDMV/JAR`: from the active cache, else read (and cached).
// `Err` holds the error of a failed read, and nothing when the jar was refused.
fn load_jar(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    entry: &crate::udf::DirEntry,
) -> std::result::Result<SharedBytes, Option<crate::error::Error>> {
    let path = format!("/BDMV/JAR/{}", entry.name);
    let hit = JAR_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|cache| cache.jars.get(&path).cloned())
    });
    if let Some(bytes) = hit {
        return Ok(bytes);
    }
    // One sector more than the file: its ICB is read too.
    if !charge_read(entry.size.saturating_add(2048)) {
        return Err(None);
    }
    // No more than the stated size is read or held: that is what both budgets are charged.
    let size = usize::try_from(entry.size).unwrap_or(usize::MAX);
    let bytes = match udf.read_entry_limited(reader, entry, Some(size)) {
        Ok(bytes) => SharedBytes::from(bytes),
        Err(e) => {
            tracing::warn!(jar = ?entry.name, error_code = e.code(), "jar: cannot be read");
            return Err(Some(e));
        }
    };
    // Every entry the zip reader loads starts with this signature, wherever the directory is.
    let data = bytes.as_ref();
    let (mut entries, mut extra) = (0usize, 0usize);
    for at in memchr::memmem::find_iter(data, CDFH_SIG) {
        entries += 1;
        if let Some(&[lo, hi]) = data.get(at + 30..at + 32) {
            extra += usize::from(u16::from_le_bytes([lo, hi]));
        }
        if entries > MAX_JAR_ENTRIES || extra > MAX_JAR_EXTRA_BYTES {
            break;
        }
    }
    let refused = if entries > MAX_JAR_ENTRIES {
        Some("jar: too many entries; not opened")
    } else {
        (extra > MAX_JAR_EXTRA_BYTES).then_some("jar: too many extra fields; not opened")
    };
    if let Some(why) = refused {
        tracing::warn!(jar = ?entry.name, "{why}");
        keep_unopenable(&entry.name);
        return Err(None);
    }
    JAR_CACHE.with(|c| {
        if let Some(cache) = c.borrow_mut().as_mut() {
            let len = bytes.0.len();
            if cache.bytes.saturating_add(len) <= MAX_CACHED_JAR_BYTES {
                cache.bytes += len;
                cache.jars.insert(path, bytes.clone());
            }
        }
    });
    Ok(bytes)
}

// `entry` opened in place: its directory and the entries used are read on demand. With it, where
// the archive starts.
fn jar_in_place<'a>(
    reader: &'a mut dyn SectorSource,
    udf: &UdfFs,
    entry: &crate::udf::DirEntry,
) -> Option<(Box<dyn ReadSeek + 'a>, Option<u64>)> {
    let extents = udf.extents_abs_at(reader, entry.meta_lba).ok()?;
    if !extents.iter().all(|e| e.recorded || e.len == 0) {
        return None;
    }
    let extents = extents.iter().map(|e| (e.lba, e.len as u64)).collect();
    let mut jar = ExtentReader::new(reader, extents, entry.size);
    let offset = jar.zip_tail_offset()?;
    Some((Box::new(jar), Some(offset)))
}

/// Open every top-level `*.jar` in `/BDMV/JAR/` and yield each `(entry_name, jar)` to `f`
/// until it returns `Some`. Large jars are read in place, as [`visit_jars`] does.
///
/// "Top-level" means entries directly under `/BDMV/JAR/`, not nested under a subdir. A jar
/// that cannot be read or opened is skipped.
#[cfg(test)]
pub fn for_each_jar<R, F>(reader: &mut dyn SectorSource, udf: &UdfFs, mut f: F) -> Option<R>
where
    F: FnMut(&str, &mut DiscJar<'_>) -> Option<R>,
{
    visit_jars(reader, udf, |name, jar| f(name, jar?))
}

/// Offers each top-level jar that may hold `prefix` (one of [`FRAMEWORKS`]) to `f` until it
/// returns `Some`; a jar that cannot be read or opened is logged and offered as `None`. Neither
/// read nor offered: the jars `skip` names, and those this scan already found without `prefix`.
pub(super) fn for_each_jar_with<R>(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    prefix: &str,
    skip: &dyn Fn(&str) -> bool,
    mut f: impl FnMut(&str, Option<&mut DiscJar<'_>>) -> Option<R>,
) -> Option<R> {
    debug_assert!(
        FRAMEWORKS.contains(&prefix),
        "{prefix} is not in FRAMEWORKS"
    );
    let which = FRAMEWORKS.iter().position(|&p| p == prefix);
    let ruled_out = |name: &str| {
        which
            .zip(kept_frameworks(name))
            .is_some_and(|(i, held)| !held[i])
    };
    visit_jars_skipping(
        reader,
        udf,
        IN_MEMORY_JAR_BYTES,
        &|name| skip(name) || ruled_out(name),
        |name, jar| {
            if jar.is_none() {
                tracing::warn!(jar = ?name, "jar: cannot be read or opened; any labels in it are skipped");
            }
            f(name, jar)
        },
    )
}

fn is_jar(e: &crate::udf::DirEntry) -> bool {
    !e.is_dir && e.name.to_ascii_lowercase().ends_with(".jar")
}

/// A seekable byte source for a jar: in memory, or read from disc on demand.
pub trait ReadSeek: Read + Seek {}
impl<T: Read + Seek> ReadSeek for T {}

/// A jar opened by [`visit_jars`].
pub type DiscJar<'a> = ZipArchive<Box<dyn ReadSeek + 'a>>;

// Jars up to this size are read whole; larger ones (image-heavy menus, past the
// UDF whole-file cap) are opened in place, reading only the directory and entries used.
const IN_MEMORY_JAR_BYTES: u64 = 64 * 1024 * 1024;

/// Open every top-level `*.jar` in `/BDMV/JAR/` and yield each to `f` until it returns `Some`.
/// A jar that could not be read or opened comes as `None`, so a caller can tell a skipped jar
/// from an absent one. Large jars are read in place.
pub fn visit_jars<R, F>(reader: &mut dyn SectorSource, udf: &UdfFs, f: F) -> Option<R>
where
    F: FnMut(&str, Option<&mut DiscJar<'_>>) -> Option<R>,
{
    visit_jars_limited(reader, udf, IN_MEMORY_JAR_BYTES, f)
}

pub(crate) fn visit_jars_limited<R, F>(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    in_memory_max: u64,
    f: F,
) -> Option<R>
where
    F: FnMut(&str, Option<&mut DiscJar<'_>>) -> Option<R>,
{
    visit_jars_skipping(reader, udf, in_memory_max, &|_| false, f)
}

// `visit_jars_limited` without the jars `skip` names: those are neither read nor offered.
fn visit_jars_skipping<R, F>(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    in_memory_max: u64,
    skip: &dyn Fn(&str) -> bool,
    mut f: F,
) -> Option<R>
where
    F: FnMut(&str, Option<&mut DiscJar<'_>>) -> Option<R>,
{
    let jar_dir = udf.find_dir("/BDMV/JAR")?;
    for entry in jar_dir
        .entries
        .iter()
        .filter(|e| is_jar(e) && !skip(&e.name))
    {
        let src: Option<(Box<dyn ReadSeek + '_>, Option<u64>)> = if unopenable(&entry.name) {
            None
        } else if entry.size <= in_memory_max {
            match load_jar(reader, udf, entry) {
                Ok(b) => Some((Box::new(Cursor::new(b)) as Box<dyn ReadSeek>, None)),
                // A bad sector costs the entries on it: the rest still open in place.
                Err(Some(e))
                    if entry.size > DETECT_IN_MEMORY_JAR_BYTES
                        && !crate::keys::evidence::fatal_read_of(reader, &e) =>
                {
                    jar_in_place(reader, udf, entry)
                }
                Err(_) => None,
            }
        } else {
            jar_in_place(reader, udf, entry)
        };
        // zip 9's offset detection reads the whole file: a jar on disc gets the offset
        // its EOCD already gave, so opening it reads only the central directory.
        let whole = matches!(src, Some((_, None)));
        let mut archive = src.and_then(|(s, offset)| match offset {
            Some(at) => {
                let known = zip::read::Config {
                    archive_offset: zip::read::ArchiveOffset::Known(at),
                };
                open_within(s, known, 0)
            }
            None => open_zip(s),
        });
        // A failed in-place open is not recorded: the whole read may still work.
        if whole && archive.is_none() {
            keep_unopenable(&entry.name);
        }
        // Later detectors answer from this, without opening the jar again.
        if let Some(a) = &archive
            && kept_frameworks(&entry.name).is_none()
        {
            keep_frameworks(&entry.name, a);
        }
        if let Some(r) = f(&entry.name, archive.as_mut()) {
            return Some(r);
        }
    }
    None
}

// Sectors fetched per on-demand read.
const CHUNK_SECTORS: u64 = 32;

// A zip's end-of-central-directory record: signature, within the last 64 KiB + 22 bytes.
const EOCD_SIG: &[u8; 4] = b"PK\x05\x06";
const EOCD_SEARCH: u64 = 65_535 + 22;
// Cap on EOCD candidates checked (each may read the CD start): stray signatures
// in a hostile tail cannot multiply reads.
pub(crate) const MAX_EOCD_PROBES: usize = 4;
// Central-directory file header signature.
const CDFH_SIG: &[u8; 4] = b"PK\x01\x02";
// Cap on the central directory of a jar opened in place. With `EOCD_SEARCH` added for the
// records after it, it bounds the stretch of file the zip reader can load entries from.
const MAX_CENTRAL_DIR_BYTES: u64 = 16 * 1024 * 1024;
// What the zip reader may read to open a jar, past its search for the directory: twice the largest
// directory. It falls back from each end record that fails to the one before, and keeps the
// entries of each.
const MAX_OPEN_READ_BYTES: u64 = 2 * MAX_CENTRAL_DIR_BYTES;
// Cap on the entries of a jar read whole: as many as a zip without ZIP64 can state.
const MAX_JAR_ENTRIES: usize = u16::MAX as usize;
// Cap on the extra fields of a jar's directory: the zip reader keeps a value of some 40 bytes
// for each, and the shortest takes 4. Every entry a jar can have still gets 64 bytes.
const MAX_JAR_EXTRA_BYTES: usize = 4 << 20;
// Failed reads one open jar may cost: on a live drive each can be a timeout.
const MAX_JAR_READ_FAULTS: u8 = 4;
// ZIP64 end-of-central-directory locator: 20 bytes, directly before the EOCD.
const ZIP64_LOCATOR_SIG: &[u8; 4] = b"PK\x06\x07";

/// `Read + Seek` over a UDF file's absolute `(lba, byte length)` extents, fetching
/// sectors on demand (one cached chunk, aligned to the read direction). Reads end at
/// the file's byte `size`.
pub struct ExtentReader<'a> {
    reader: &'a mut dyn SectorSource,
    extents: Vec<(u32, u64)>,
    size: u64,
    pos: u64,
    buf: Vec<u8>,
    buf_start: u64,
    // Failed reads of `reader`: past `MAX_JAR_READ_FAULTS` no more is asked of it.
    faults: u8,
    // Disc sectors of a chunk that failed: read one at a time. A single one is bad itself and is
    // not asked for again.
    rough: Option<(u64, u64)>,
}

impl<'a> ExtentReader<'a> {
    pub fn new(reader: &'a mut dyn SectorSource, extents: Vec<(u32, u64)>, size: u64) -> Self {
        Self {
            reader,
            extents,
            size,
            pos: 0,
            buf: Vec::new(),
            buf_start: 0,
            faults: 0,
            rough: None,
        }
    }

    /// Where the archive starts, if the tail holds a consistent EOCD: comment within the file and a CDFH
    /// signature at `cd_offset` or at `eocd - cd_size` (prepended data). Checked before
    /// the zip reader's backward search (which rescans the whole file on a bad EOCD),
    /// so a damaged jar costs a few bounded reads. Leaves the tail cached. `Some` is
    /// where the archive starts (the prepended bytes): given it, a zip reader reads
    /// only the central directory.
    pub fn zip_tail_offset(&mut self) -> Option<u64> {
        let offset = self.find_eocd()?;
        self.seek(SeekFrom::Start(0)).ok()?;
        Some(offset)
    }

    // The archive offset from the last EOCD in the tail that passes the consistency checks.
    // `None` too when the zip reader could settle on a record that did not pass them: it
    // walks the entry count from a directory's start, whatever size the record states.
    fn find_eocd(&mut self) -> Option<u64> {
        let n = self.size.min(EOCD_SEARCH);
        let tail_start = self.size - n;
        let tail = self.cache_span(tail_start)?;
        let le32 = |b: &[u8], o: usize| u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]);
        // The longest stretch of file a directory may be loaded from.
        let max_span = MAX_CENTRAL_DIR_BYTES + EOCD_SEARCH;
        let (mut probes, mut earlier) = (0, 0);
        let mut found = None;
        // `(EOCD position, cd_offset)` of the later records passed over.
        let mut skipped = Vec::new();
        for at in (0..tail.len().saturating_sub(21)).rev() {
            let rec = &tail[at..];
            if &rec[..4] != EOCD_SIG {
                continue;
            }
            if found.is_none() {
                probes += 1;
                if probes > MAX_EOCD_PROBES {
                    return None;
                }
            }
            let eocd = tail_start + at as u64;
            let comment = u16::from_le_bytes([rec[20], rec[21]]) as u64;
            let (cd_size, cd_offset) = (le32(rec, 12) as u64, le32(rec, 16) as u64);
            if eocd + 22 + comment > self.size {
                continue;
            }
            // With ZIP64 the zip reader takes the directory from a record not checked here.
            let zip64 = match at.checked_sub(20) {
                Some(l) => tail[l..l + 4] == ZIP64_LOCATOR_SIG[..],
                None => eocd >= 20, // hidden before the tail: cannot be ruled out
            };
            if zip64 && (found.is_none() || self.size > max_span) {
                tracing::warn!("jar: ZIP64 directory not opened in place");
                return None;
            }
            // The zip reader falls back to an earlier record when a later one does not parse.
            if let Some(offset) = found {
                let start = cd_offset + offset;
                if start < eocd && self.size - start > max_span {
                    earlier += 1;
                    if earlier > MAX_EOCD_PROBES || self.cdfh_at(start, &tail, tail_start) {
                        return None;
                    }
                }
                continue;
            }
            let at_offset = cd_offset + cd_size <= eocd;
            let offset = if at_offset && self.cdfh_at(cd_offset, &tail, tail_start) {
                Some(0)
            } else if cd_size <= eocd && self.cdfh_at(eocd - cd_size, &tail, tail_start) {
                (eocd - cd_size).checked_sub(cd_offset)
            } else {
                None
            };
            let Some(offset) = offset else {
                skipped.push((eocd, cd_offset));
                continue;
            };
            // The zip reader tries the later records first, at this archive offset.
            for &(later, cd_offset) in &skipped {
                let start = cd_offset + offset;
                if start < later && self.cdfh_at(start, &tail, tail_start) {
                    return None;
                }
            }
            let span = self.size.checked_sub(offset.checked_add(cd_offset)?)?;
            if span > max_span {
                tracing::warn!(span, "jar: central directory not opened in place");
                return None;
            }
            found = Some(offset);
        }
        if found.is_some() {
            self.buf = tail;
            self.buf_start = tail_start;
        }
        found
    }

    // Whether a CDFH signature sits at `off` (from the cached tail when inside it).
    fn cdfh_at(&mut self, off: u64, tail: &[u8], tail_start: u64) -> bool {
        if off >= tail_start {
            let i = (off - tail_start) as usize;
            return tail.get(i..i + 4) == Some(CDFH_SIG.as_slice());
        }
        let mut sig = [0u8; 4];
        self.seek(SeekFrom::Start(off)).is_ok()
            && self.read_exact(&mut sig).is_ok()
            && &sig == CDFH_SIG
    }

    // Cache the sectors covering [from, size) as one chunk and return those bytes.
    fn cache_span(&mut self, from: u64) -> Option<Vec<u8>> {
        let covered = self.buf_start <= from
            && self.buf_start + self.buf.len() as u64 >= self.size
            && !self.buf.is_empty();
        if !covered {
            self.fill_sectors(from, self.size).ok()?;
        }
        if self.buf_start <= from && self.buf_start + self.buf.len() as u64 >= self.size {
            return self
                .buf
                .get((from - self.buf_start) as usize..)
                .map(<[u8]>::to_vec);
        }
        // Tail straddles extents: read it through the chunked path.
        let mut tail = vec![0u8; (self.size - from) as usize];
        self.seek(SeekFrom::Start(from)).ok()?;
        self.read_exact(&mut tail).ok()?;
        Some(tail)
    }

    // Load the sectors covering [from, to) when they lie in one extent; otherwise a
    // regular forward chunk at `from`.
    fn fill_sectors(&mut self, from: u64, to: u64) -> std::io::Result<()> {
        let mut base = 0u64;
        for &(lba, len) in &self.extents {
            if from < base + len {
                if to > base + len {
                    self.pos = from;
                    return self.fill(false);
                }
                let first = (from - base) / 2048;
                let end = (to - base).div_ceil(2048);
                return self.load(lba, base, len, first, end);
            }
            base += len;
        }
        Err(std::io::ErrorKind::UnexpectedEof.into())
    }

    // Load a chunk holding `self.pos`: ending at it when reading backwards, else
    // starting at it. Only the extent's own bytes are exposed.
    fn fill(&mut self, backward: bool) -> std::io::Result<()> {
        let mut base = 0u64;
        for &(lba, len) in &self.extents {
            if self.pos < base + len {
                let sec = (self.pos - base) / 2048;
                let at = u64::from(lba) + sec;
                if let Some((s, e)) = self.rough.filter(|r| (r.0..r.1).contains(&at)) {
                    if e - s == 1 {
                        return Err(std::io::ErrorKind::Other.into());
                    }
                    return self.load_one(lba, base, len, sec);
                }
                let first = if backward {
                    sec.saturating_sub(CHUNK_SECTORS - 1)
                } else {
                    sec
                };
                let end = (first + CHUNK_SECTORS).min(len.div_ceil(2048));
                let got = self.load(lba, base, len, first, end);
                if got.is_ok() || end - first == 1 {
                    return got;
                }
                self.rough = Some((u64::from(lba) + first, u64::from(lba) + end));
                return self.load_one(lba, base, len, sec);
            }
            base += len;
        }
        Err(std::io::ErrorKind::UnexpectedEof.into())
    }

    // The one sector `sec` of the extent at `lba`, beside a chunk that failed.
    fn load_one(&mut self, lba: u32, base: u64, len: u64, sec: u64) -> std::io::Result<()> {
        let at = u64::from(lba) + sec;
        self.load(lba, base, len, sec, sec + 1)
            .inspect_err(|_| self.rough = Some((at, at + 1)))
    }

    // Read sectors [first, end) of the extent at `lba` (file offset `base`, `len`
    // bytes) into the cache, exposing only the extent's own bytes.
    fn load(&mut self, lba: u32, base: u64, len: u64, first: u64, end: u64) -> std::io::Result<()> {
        let count = u16::try_from(end - first).map_err(|_| std::io::ErrorKind::InvalidData)?;
        let start = u32::try_from(first)
            .ok()
            .and_then(|f| lba.checked_add(f))
            .ok_or(std::io::ErrorKind::InvalidData)?;
        // A bad sector costs the entries on it; a jar with several stops here.
        if self.faults >= MAX_JAR_READ_FAULTS {
            return Err(std::io::ErrorKind::Other.into());
        }
        if !charge_read(u64::from(count) * 2048) {
            return Err(std::io::ErrorKind::Other.into());
        }
        let mut buf = vec![0u8; count as usize * 2048];
        let got = self
            .reader
            .read_sectors(start, count, &mut buf, true)
            .inspect_err(|_| self.faults += 1)?;
        if got < buf.len() {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.truncate((len - first * 2048).min(buf.len() as u64) as usize);
        self.buf = buf;
        self.buf_start = base + first * 2048;
        Ok(())
    }
}

impl Read for ExtentReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.size || out.is_empty() {
            return Ok(0);
        }
        let cached =
            self.pos >= self.buf_start && self.pos < self.buf_start + self.buf.len() as u64;
        if !cached {
            // Fill backwards only for a seek just below the cached chunk (a backward
            // scan); any other jump fills forward from the target.
            let backward = !self.buf.is_empty()
                && self.pos < self.buf_start
                && self.buf_start - self.pos <= CHUNK_SECTORS * 2048;
            self.fill(backward)?;
        }
        let off = (self.pos - self.buf_start) as usize;
        let n = out
            .len()
            .min(self.buf.len() - off)
            .min((self.size - self.pos) as usize);
        out[..n].copy_from_slice(&self.buf[off..off + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for ExtentReader<'_> {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        let pos = match to {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::End(d) => self.size.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        self.pos = pos.ok_or(std::io::ErrorKind::InvalidInput)?;
        Ok(self.pos)
    }
}

/// True if any entry in this jar's central directory starts with
/// `prefix`. Fast — only reads filenames, never extracts bytes.
///
/// Used by parsers as a cheap "is this MY framework's jar?" check
/// (e.g. `has_path_prefix(archive, "com/dbp/")` for dbp,
/// `has_path_prefix(archive, "com/bydeluxe/")` for Deluxe).
pub fn has_path_prefix<Z: Read + Seek>(archive: &ZipArchive<Z>, prefix: &str) -> bool {
    archive
        .file_names()
        .any(|n| n.is_ok_and(|n| n.starts_with(prefix)))
}

// Jars up to this size are read whole by `any_jar_has_prefix` (one chunk); larger ones
// are opened in place so only the tail and central directory are read.
const DETECT_IN_MEMORY_JAR_BYTES: u64 = CHUNK_SECTORS * 2048;

// Which of `FRAMEWORKS` the jar `name` holds, when this scan has opened it.
fn kept_frameworks(name: &str) -> Option<[bool; FRAMEWORKS.len()]> {
    JAR_CACHE.with(|c| c.borrow().as_ref()?.frameworks.get(name).copied())
}

fn keep_frameworks<Z: Read + Seek>(name: &str, archive: &ZipArchive<Z>) {
    JAR_CACHE.with(|c| {
        if let Some(cache) = c.borrow_mut().as_mut() {
            let held = FRAMEWORKS.map(|p| has_path_prefix(archive, p));
            cache.frameworks.insert(name.to_string(), held);
        }
    });
}

/// True if any top-level `/BDMV/JAR/*.jar` has a central-directory entry starting
/// with `prefix`: a framework detector that never reads entry data.
pub fn any_jar_has_prefix(reader: &mut dyn SectorSource, udf: &UdfFs, prefix: &str) -> bool {
    debug_assert!(
        FRAMEWORKS.contains(&prefix),
        "{prefix} is not in FRAMEWORKS"
    );
    let Some(jar_dir) = udf.find_dir("/BDMV/JAR") else {
        return false;
    };
    let which = FRAMEWORKS.iter().position(|&f| f == prefix);
    // A jar another detector or parser already opened is answered from the cache, unread.
    let mut cached: HashSet<&str> = HashSet::new();
    for e in jar_dir.entries.iter().filter(|e| is_jar(e)) {
        let known = which.zip(kept_frameworks(&e.name)).map(|(i, held)| held[i]);
        if let Some(holds) = known {
            if holds {
                return true;
            }
            cached.insert(e.name.as_str());
        }
    }
    let mut unopened: HashSet<String> = HashSet::new();
    let hit = visit_jars_skipping(
        reader,
        udf,
        DETECT_IN_MEMORY_JAR_BYTES,
        &|name| cached.contains(name),
        |name, jar| match jar {
            Some(j) => has_path_prefix(j, prefix).then_some(()),
            None => {
                unopened.insert(name.to_string());
                None
            }
        },
    );
    if hit.is_some() {
        return true;
    }
    // A jar the in-place open cannot handle (unrecorded extent, ZIP64, odd tail) still
    // detects through a whole-file read.
    for e in jar_dir
        .entries
        .iter()
        .filter(|e| is_jar(e) && unopened.contains(&e.name))
    {
        // One that was opened in place gets a whole read; a smaller one has had it.
        let whole = (!unopenable(&e.name)
            && e.size > DETECT_IN_MEMORY_JAR_BYTES
            && e.size <= IN_MEMORY_JAR_BYTES)
            .then(|| load_jar(reader, udf, e))
            .and_then(|r| r.ok())
            .and_then(|b| {
                let jar = open_zip(Cursor::new(b));
                if jar.is_none() {
                    keep_unopenable(&e.name);
                }
                jar
            });
        if let Some(z) = whole {
            keep_frameworks(&e.name, &z);
            if has_path_prefix(&z, prefix) {
                return true;
            }
        } else if !read_budget_spent() {
            tracing::warn!(
                jar = ?e.name,
                size = e.size,
                "jar: cannot be opened; not searched for labels"
            );
        }
    }
    false
}

/// Iterate every `.class` entry, parse it with [`class_reader`](super::class_reader)
/// and call `f` until it returns `Some`. Entries that fail to read or parse are
/// skipped. Every inflated byte is charged to `budget`; the walk stops once it is
/// spent, so a caller sweeping many jars bounds total inflation.
#[cfg(test)]
pub fn try_each_class_budgeted<Z: Read + Seek, R, F>(
    archive: &mut ZipArchive<Z>,
    budget: &mut u64,
    mut f: F,
) -> Option<R>
where
    F: FnMut(&str, &ClassFile) -> Option<R>,
{
    try_each_class_checked(archive, budget, |name, class| f(name, class?))
}

/// Parse each `.class` entry, as a sweep charged to `budget`, until `f` returns `Some`. A class
/// that could not be read comes as `None`, so a caller can tell a complete sweep from a partial
/// one; a class that reads but does not parse is skipped.
pub(crate) fn try_each_class_checked<Z: Read + Seek, R>(
    archive: &mut ZipArchive<Z>,
    budget: &mut u64,
    mut f: impl FnMut(&str, Option<&ClassFile>) -> Option<R>,
) -> Option<R> {
    let is_class = |n: &str| n.ends_with(".class");
    walk_entries(
        archive,
        is_class,
        MAX_CLASS_BYTES,
        budget,
        |_, name, bytes, _| match bytes {
            None => f(name, None),
            // Read whole but not a class we parse: skipped, and the sweep is still complete.
            Some(b) => f(name, Some(&ClassFile::parse(b).ok()?)),
        },
    )
}

/// Parse the one `.class` entry named `entry_name` (its full jar path) and call `f` on it.
/// Every other entry is skipped by name, so it is neither inflated nor charged to `budget`.
#[cfg(test)]
pub fn try_class_budgeted<Z: Read + Seek, R, F>(
    archive: &mut ZipArchive<Z>,
    entry_name: &str,
    budget: &mut u64,
    mut f: F,
) -> Option<R>
where
    F: FnMut(&ClassFile) -> Option<R>,
{
    let is_target = |n: &str| n == entry_name;
    try_each_entry(archive, is_target, MAX_CLASS_BYTES, budget, |_, bytes| {
        f(&ClassFile::parse(bytes).ok()?)
    })
}

/// [`try_each_class_budgeted`] visiting every class (no short-circuit).
#[cfg(test)]
pub fn for_each_class_budgeted<Z: Read + Seek, F>(
    archive: &mut ZipArchive<Z>,
    budget: &mut u64,
    mut f: F,
) where
    F: FnMut(&str, &ClassFile),
{
    let _: Option<()> = try_each_class_budgeted(archive, budget, |name, class| {
        f(name, class);
        None
    });
}

/// Offers each non-`.class`, non-directory entry whose name satisfies `want` (checked before
/// anything is inflated) to `f` until it returns `Some`, reading at most `cap` bytes of each and
/// charging them to `budget`. An entry that could not be read comes as `None`.
pub(crate) fn try_each_resource_checked<Z: Read + Seek, R>(
    archive: &mut ZipArchive<Z>,
    want: impl Fn(&str) -> bool,
    cap: u64,
    budget: &mut u64,
    mut f: impl FnMut(&str, Option<&[u8]>) -> Option<R>,
) -> Option<R> {
    let is_resource =
        |n: &str| !n.ends_with('/') && !n.to_ascii_lowercase().ends_with(".class") && want(n);
    walk_entries(archive, is_resource, cap, budget, |_, name, bytes, _| {
        f(name, bytes)
    })
}

/// [`try_each_resource_checked`] without the entries that could not be read.
#[cfg(test)]
pub fn try_each_resource<Z: Read + Seek, R, F>(
    archive: &mut ZipArchive<Z>,
    want: impl Fn(&str) -> bool,
    cap: u64,
    budget: &mut u64,
    mut f: F,
) -> Option<R>
where
    F: FnMut(&str, &[u8]) -> Option<R>,
{
    try_each_resource_checked(archive, want, cap, budget, |name, bytes| f(name, bytes?))
}

// Filter by central-directory name, then inflate at most `cap` bytes (declared size is
// untrusted). An entry the budget cannot cover is not offered and stops the walk (logged
// once, by the walk that ran it out); one that exactly fits is complete.
#[cfg(test)]
fn try_each_entry<Z: Read + Seek, R>(
    archive: &mut ZipArchive<Z>,
    want: impl Fn(&str) -> bool,
    cap: u64,
    budget: &mut u64,
    mut f: impl FnMut(&str, &[u8]) -> Option<R>,
) -> Option<R> {
    walk_entries(archive, want, cap, budget, |_, name, bytes, _| {
        f(name, bytes?)
    })
}

fn budget_spent(had_budget: bool, entry: usize) {
    if had_budget {
        tracing::warn!(entry, "jar: inflate budget exhausted, sweep truncated");
    }
}

// Offers each entry `want` names, as `None` when it cannot be opened or read, with its zip
// index and what it cost. One name and one byte buffer are reused across entries.
fn walk_entries<Z: Read + Seek, R>(
    archive: &mut ZipArchive<Z>,
    want: impl Fn(&str) -> bool,
    cap: u64,
    budget: &mut u64,
    mut f: impl FnMut(usize, &str, Option<&[u8]>, u64) -> Option<R>,
) -> Option<R> {
    let had_budget = *budget > 0;
    let mut name = String::new();
    let mut bytes = Vec::new();
    for i in 0..archive.len() {
        name.clear();
        // A name that is not valid text names no entry a parser looks for.
        match archive.name_for_index(i) {
            Some(Ok(n)) if want(&n) => name.push_str(&n),
            _ => continue,
        }
        if *budget == 0 {
            budget_spent(had_budget, i);
            return None;
        }
        bytes.clear();
        let (mut read_ok, mut charge) = (false, 0u64);
        if let Ok(entry) = archive.by_index(i) {
            let compressed = entry.compressed_size();
            read_ok = entry
                .take(cap.min(budget.saturating_add(1)))
                .read_to_end(&mut bytes)
                .is_ok();
            // Whichever is larger, read or inflated: empty deflate blocks inflate to nothing.
            charge = compressed.max(bytes.len() as u64);
        }
        if charge > *budget {
            *budget = 0;
            budget_spent(had_budget, i);
            return None;
        }
        *budget -= charge;
        if let Some(r) = f(i, &name, read_ok.then_some(&bytes[..]), charge) {
            return Some(r);
        }
    }
    None
}

// Cap on the parsed classes one `ClassSweep` holds. A parsed class can be ten times its bytes,
// so a tiny jar of dense constant pools would otherwise fill memory under the inflate budget.
const MAX_SWEEP_PARSED_BYTES: usize = 64 * 1024 * 1024;

/// One budgeted sweep of a jar's `.class` entries, kept so later passes reuse it: each class
/// is inflated once, and every replay charges its budget exactly as a fresh sweep of the jar
/// would (same order, sizes and stopping point). Classes are held parsed up to
/// [`MAX_SWEEP_PARSED_BYTES`], and past it as their bytes, parsed again by each replay.
pub(crate) struct ClassSweep {
    entries: Vec<SweptClass>,
}

// One charged `.class` entry.
struct SweptClass {
    index: usize,
    name: String,
    // What reading it cost the budget.
    charge: u64,
    class: KeptClass,
}

enum KeptClass {
    Parsed(ClassFile),
    Bytes(Box<[u8]>),
    // Its read or parse failed.
    Unusable,
}

impl ClassSweep {
    /// Sweep every `.class` entry of `archive`, calling `f` on each one that parses, and keep the
    /// sweep.
    pub(crate) fn record<Z: Read + Seek>(
        archive: &mut ZipArchive<Z>,
        budget: &mut u64,
        f: impl FnMut(&str, &ClassFile),
    ) -> Self {
        Self::record_within(archive, budget, MAX_SWEEP_PARSED_BYTES, f)
    }

    // `record` holding at most `room` bytes of parsed classes.
    fn record_within<Z: Read + Seek>(
        archive: &mut ZipArchive<Z>,
        budget: &mut u64,
        mut room: usize,
        mut f: impl FnMut(&str, &ClassFile),
    ) -> Self {
        let mut entries = Vec::new();
        let is_class = |n: &str| n.ends_with(".class");
        let _: Option<()> = walk_entries(
            archive,
            is_class,
            MAX_CLASS_BYTES,
            budget,
            |i, name, bytes, charge| {
                let class = bytes.and_then(|b| ClassFile::parse(b).ok());
                if let Some(c) = &class {
                    f(name, c);
                }
                let class = match class {
                    Some(c) => match room.checked_sub(c.heap_bytes()) {
                        Some(left) => {
                            room = left;
                            KeptClass::Parsed(c)
                        }
                        None => KeptClass::Bytes(bytes.unwrap_or_default().into()),
                    },
                    None => KeptClass::Unusable,
                };
                entries.push(SweptClass {
                    index: i,
                    name: name.to_string(),
                    charge,
                    class,
                });
                None
            },
        );
        ClassSweep { entries }
    }

    /// Classes whose read or parse failed: what they hold is unknown.
    pub(crate) fn unusable(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| matches!(e.class, KeptClass::Unusable))
            .count()
    }

    /// Calls `f` on each class of the kept sweep, charging `budget` as a fresh sweep would.
    pub(crate) fn for_each(&self, budget: &mut u64, mut f: impl FnMut(&str, &ClassFile)) {
        let _: Option<()> = self.replay(
            budget,
            |_| true,
            |name, class| {
                f(name, class);
                None
            },
        );
    }

    /// Parse the one kept class named `entry_name` and call `f` on it, charged as a fresh read of it
    /// would be.
    pub(crate) fn try_class<R>(
        &self,
        entry_name: &str,
        budget: &mut u64,
        mut f: impl FnMut(&ClassFile) -> Option<R>,
    ) -> Option<R> {
        self.replay(budget, |n| n == entry_name, |_, class| f(class))
    }

    // The budget is only ever lower than when the sweep was kept, so a kept charge (its read cut
    // at that budget + 1) still exceeds this budget exactly when the real entry would.
    fn replay<R>(
        &self,
        budget: &mut u64,
        want: impl Fn(&str) -> bool,
        mut f: impl FnMut(&str, &ClassFile) -> Option<R>,
    ) -> Option<R> {
        let had_budget = *budget > 0;
        for e in self.entries.iter().filter(|e| want(&e.name)) {
            if e.charge > *budget || *budget == 0 {
                *budget = 0;
                budget_spent(had_budget, e.index);
                return None;
            }
            *budget -= e.charge;
            let r = match &e.class {
                KeptClass::Parsed(c) => f(&e.name, c),
                KeptClass::Bytes(b) => ClassFile::parse(b).ok().and_then(|c| f(&e.name, &c)),
                KeptClass::Unusable => None,
            };
            if r.is_some() {
                return r;
            }
        }
        None
    }
}

#[cfg(test)]
#[path = "jar_tests.rs"]
mod tests;
