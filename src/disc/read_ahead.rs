//! The diagnostic bundle of a disc's structure files, read with per-file read-ahead.

use super::{DEFAULT_BATCH_SECTORS_OPTICAL, Disc, ScanReads};
use crate::consts::{SECTOR_BYTES, SECTOR_BYTES_U64};
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::udf;

impl Disc {
    /// Read a disc's **structure metadata** for diagnostics, as `(relative_path, bytes)` of each
    /// index file that drives title enumeration and main-feature selection: `BDMV/index.bdmv`,
    /// `MovieObject.bdmv`, `PLAYLIST/*.mpls`, `CLIPINF/*.clpi`, `BDJO/*.bdjo`, `META/DL/*.xml`,
    /// DVD `VIDEO_TS/*.IFO`. No essence and no AACS keys are read, so the result is safe to share
    /// in a bug report (a few hundred KB). Missing or unreadable files are skipped; unsafe disc
    /// names are dropped; capped at 8192 files / 64 MiB. A Stop returns [`Error::Halted`], a lost
    /// source its own error. Powers `freemkv info … --share` (issue #45).
    pub fn read_structure_files(reader: &mut dyn SectorSource) -> Result<Vec<(String, Vec<u8>)>> {
        // Aggregate caps: a crafted image can list thousands of large files.
        const MAX_FILES: usize = 8192;
        const MAX_BYTES: u64 = 64 * 1024 * 1024;

        let mut buffered = udf::BufferedSectorReader::new(reader, DEFAULT_BATCH_SECTORS_OPTICAL);
        let udf_fs = udf::read_filesystem_buffered(&mut buffered, 0)?;

        // `(rel, declared size, ICB)` of the plain-named files in `dir` matching `pred`, sorted.
        // Of case variants keep the first in directory order: the one a read resolves to,
        // and the only one a case-insensitive host can hold.
        let list = |dir: &str, pred: &dyn Fn(&str) -> bool| -> Vec<(String, u64, u32)> {
            let mut seen = std::collections::HashSet::new();
            let mut v: Vec<(String, u64, u32)> = udf_fs
                .find_dir(&format!("/{dir}"))
                .map(|d| {
                    d.entries
                        .iter()
                        .filter(|e| !e.is_dir && is_plain_file_name(&e.name) && pred(&e.name))
                        .filter(|e| seen.insert(e.name.to_ascii_lowercase()))
                        .map(|e| (format!("{dir}/{}", e.name), e.size, e.meta_lba))
                        .collect()
                })
                .unwrap_or_default();
            v.sort();
            v
        };

        // Nav files are bundled under their canonical names, whatever the disc casing.
        let mut wanted = Vec::new();
        for top in ["index.bdmv", "MovieObject.bdmv"] {
            if let Some((_, size, icb)) =
                list("BDMV", &|n: &str| n.eq_ignore_ascii_case(top)).first()
            {
                wanted.push((format!("BDMV/{top}"), *size, *icb));
            }
        }
        for (dir, ext) in [
            ("BDMV/PLAYLIST", ".mpls"),
            ("BDMV/CLIPINF", ".clpi"),
            ("BDMV/BDJO", ".bdjo"),
            ("BDMV/META/DL", ".xml"),
            ("VIDEO_TS", ".ifo"),
        ] {
            wanted.extend(list(dir, &|n: &str| n.to_ascii_lowercase().ends_with(ext)));
        }

        let mut out: Vec<(String, Vec<u8>)> = Vec::new();
        let mut total: u64 = 0;
        let mut omitted: usize = 0;
        let wanted_count = wanted.len();
        // The File Entries in a few commands. Past them only a file's own sectors are read: what
        // follows a small file may be scrambled.
        let mut entries: Vec<(u32, u32)> = wanted
            .iter()
            .take(MAX_FILES)
            .filter_map(|(_, _, icb)| Some((udf_fs.meta_to_abs(*icb).ok()?, 1)))
            .collect();
        entries.sort_unstable();
        entries.dedup();
        buffered.prefetch_ranges(&entries)?;
        buffered.no_read_ahead();
        let mut reads = ScanReads::buffered(&mut buffered);
        let mut failed = 0usize;
        let mut failed_bytes = 0u64;
        let mut descriptors = 0u32;
        for (i, (rel, size, icb)) in wanted.into_iter().enumerate() {
            if out.len() + failed >= MAX_FILES
                || failed_bytes > MAX_BYTES
                || descriptors > udf::MAX_TOTAL_DIR_SECTORS
            {
                omitted += wanted_count - i;
                break;
            }
            if total.saturating_add(size) > MAX_BYTES {
                omitted += 1;
                continue;
            }
            // Bounded by the declared size, so a lying ICB cannot exceed the budget. Its
            // descriptor chain is walked twice: here and by the read.
            let read = FileReadAhead::new(&mut reads, &udf_fs, icb).and_then(|mut ra| {
                descriptors = descriptors.saturating_add(ra.aeds.saturating_mul(2));
                let source = &mut ra as &mut dyn SectorSource;
                Ok(udf_fs.read_file_prefix(source, &format!("/{rel}"), size as usize)?)
            });
            match read {
                Ok(bytes) => {
                    total += bytes.len() as u64;
                    out.push((rel, bytes));
                }
                // Nothing more can be read; the verdict below says why.
                Err(Error::Halted | Error::SourceTerminated) => break,
                Err(e) => {
                    // A failed file cost at most its declared size in data reads.
                    failed += 1;
                    failed_bytes = failed_bytes.saturating_add(size);
                    tracing::warn!(target: "freemkv::scan", file = %rel, code = e.code(), "structure file unreadable; skipped");
                }
            }
        }
        if omitted > 0 {
            tracing::warn!(target: "freemkv::scan", omitted, files = out.len(), bytes = total, "structure bundle caps reached; files omitted");
        }
        reads.verdict(Ok(out))
    }
}

// Read-ahead confined to one file's recorded extents: a single-sector read inside an
// extent fetches up to a batch of THAT extent only (never adjacent essence). Other
// single reads (the ICB) are memoised; the caller's `recovery` flag is forwarded.
pub(super) struct FileReadAhead<'a> {
    pub(super) inner: &'a mut dyn SectorSource,
    pub(super) extents: Vec<(u32, u32)>,
    pub(super) cache: Vec<u8>,
    pub(super) cache_lba: u32,
    pub(super) cached: u32,
    // After a failed batch, read the rest of the file sector by sector.
    pub(super) batching: bool,
    pub(super) last: Option<(u32, Box<[u8; SECTOR_BYTES]>)>,
    // Continuation blocks its File Entry's chain has.
    pub(super) aeds: u32,
}

impl<'a> FileReadAhead<'a> {
    const BATCH: u32 = DEFAULT_BATCH_SECTORS_OPTICAL as u32;

    pub(super) fn new(inner: &'a mut dyn SectorSource, fs: &udf::UdfFs, icb: u32) -> Result<Self> {
        let mut ra = Self {
            inner,
            extents: Vec::new(),
            cache: Vec::new(),
            cache_lba: 0,
            cached: 0,
            batching: true,
            last: None,
            aeds: 0,
        };
        // No extent list (e.g. ICB-embedded data) just means no read-ahead.
        let mut aeds = Vec::new();
        let read = fs.extents_abs_noting(&mut ra as &mut dyn SectorSource, icb, &mut aeds);
        ra.aeds = aeds.len() as u32;
        ra.extents = match read.map_err(Error::from) {
            Ok(v) => v
                .into_iter()
                .filter(|e| e.recorded)
                .map(|e| (e.lba, (e.len as u64).div_ceil(SECTOR_BYTES_U64) as u32))
                .collect(),
            Err(Error::Halted) => return Err(Error::Halted),
            Err(_) => Vec::new(),
        };
        Ok(ra)
    }

    fn read_one(&mut self, lba: u32, buf: &mut [u8], recovery: bool) -> Result<usize> {
        if let Some((at, data)) = &self.last
            && *at == lba
        {
            buf[..SECTOR_BYTES].copy_from_slice(&data[..]);
            return Ok(SECTOR_BYTES);
        }
        if self.inner.read_sectors(lba, 1, buf, recovery)? < SECTOR_BYTES {
            return Err(Error::unread(lba));
        }
        let mut data = Box::new([0u8; SECTOR_BYTES]);
        data.copy_from_slice(&buf[..SECTOR_BYTES]);
        self.last = Some((lba, data));
        Ok(SECTOR_BYTES)
    }
}

impl SectorSource for FileReadAhead<'_> {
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
        if count != 1 || buf.len() < SECTOR_BYTES {
            return self.inner.read_sectors(lba, count, buf, recovery);
        }
        if lba >= self.cache_lba && lba - self.cache_lba < self.cached {
            let off = (lba - self.cache_lba) as usize * SECTOR_BYTES;
            buf[..SECTOR_BYTES].copy_from_slice(&self.cache[off..off + SECTOR_BYTES]);
            return Ok(SECTOR_BYTES);
        }
        let left = self
            .extents
            .iter()
            .find(|&&(start, n)| lba >= start && lba - start < n)
            .map(|&(start, n)| n - (lba - start));
        let want = if self.batching {
            left.unwrap_or(1).min(Self::BATCH)
        } else {
            1
        };
        self.cached = 0;
        if want <= 1 {
            return self.read_one(lba, buf, recovery);
        }
        self.cache.resize(want as usize * SECTOR_BYTES, 0);
        match self
            .inner
            .read_sectors(lba, want as u16, &mut self.cache, recovery)
        {
            Ok(n) if n >= want as usize * SECTOR_BYTES => {
                self.cache_lba = lba;
                self.cached = want;
                buf[..SECTOR_BYTES].copy_from_slice(&self.cache[..SECTOR_BYTES]);
                Ok(SECTOR_BYTES)
            }
            Err(Error::Halted) => Err(Error::Halted),
            // A bad sector later in the batch, or a short one, must not fail this one.
            _ => {
                self.batching = false;
                self.read_one(lba, buf, recovery)
            }
        }
    }
}

// A disc-supplied name safe to use as one path component on any host (incl. Windows).
pub(super) fn is_plain_file_name(name: &str) -> bool {
    if name.is_empty() || name.ends_with('.') || name.ends_with(' ') {
        return false; // also rejects "." and ".."
    }
    if name.chars().any(|c| {
        matches!(c, '/' | '\\' | ':' | '<' | '>' | '"' | '|' | '?' | '*') || c.is_control()
    }) {
        return false;
    }
    // Matched on the stem with trailing spaces ignored.
    let stem = name.split('.').next().unwrap_or(name);
    !crate::io::tree_sink::is_windows_reserved(stem)
}
