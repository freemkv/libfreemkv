//! The stream files on a disc and their extents, which the AACS bus map is built from.

use super::{DEFAULT_BATCH_SECTORS_OPTICAL, Disc, DiscTitle, Extent, ScanReads};
use crate::consts::SECTOR_BYTES_U64;
use crate::drive::Drive;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::udf;

// A cut stream folder may hide files no map can name: recorded like one that cannot be placed.
fn note_hidden_streams(udf_fs: &udf::UdfFs, scan: &mut StreamScan) {
    // HD DVD has no `/BDMV/STREAM` to map.
    let hidden = crate::whole_disc::hidden_streams(udf_fs)
        .filter(|_| udf_fs.find_dir("/BDMV").is_some() || udf_fs.find_dir("/HVDVD_TS").is_none());
    if let Some(sector) = hidden {
        let cut = Error::DiscRead {
            sector: sector.into(),
            status: None,
            sense: None,
        };
        let lost = crate::sector::bus_removal::UnmappedStreamFile::new;
        scan.unmapped.push(lost("/BDMV/STREAM".into(), 0, &cut));
    }
}

/// Union a set of extents into sorted, merged, disjoint `(start_lba,
/// sector_count)` ranges — the pure, testable core of
/// [`Disc::encrypted_content_ranges`]. Reuses [`crate::udf::merge_ranges`].
pub(super) fn merged_extents<'a>(extents: impl Iterator<Item = &'a Extent>) -> Vec<(u32, u32)> {
    let mut ranges: Vec<(u32, u32)> = extents.map(|e| (e.start_lba, e.sector_count)).collect();
    ranges.sort_by_key(|r| r.0);
    crate::udf::merge_ranges(&ranges)
}

// Per-file stream extents in file order; a `None` start is an unrecorded hole.
type StreamFiles = Vec<Vec<(Option<u32>, u32)>>;

// The /BDMV/STREAM walk: every locatable file's extents, plus the files that are not.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct StreamScan {
    pub(crate) files: StreamFiles,
    pub(crate) unmapped: Vec<crate::sector::bus_removal::UnmappedStreamFile>,
}

// File Entry re-reads: at most this many per file, and per scan in all (a count, not a
// timeout: a drive in its fast-fail state answers every read at once).
pub(super) const FE_REREADS_PER_FILE: u32 = 2;
pub(super) const FE_REREADS_PER_SCAN: u32 = 4;
// The engine's FAIL_PAUSE_SECS: let the drive settle before each re-read.
pub(super) const FE_REREAD_PAUSE: std::time::Duration = std::time::Duration::from_secs(5);

// The re-read allowance and pause for one /BDMV/STREAM walk; `halt` ends a pause early.
pub(crate) struct FeRereads {
    pub(super) left: u32,
    pub(super) pause: std::time::Duration,
    halt: Option<crate::halt::Halt>,
}

impl FeRereads {
    pub(crate) fn new(halt: Option<crate::halt::Halt>) -> Self {
        Self::with_pause(halt, FE_REREAD_PAUSE)
    }

    pub(super) fn with_pause(halt: Option<crate::halt::Halt>, pause: std::time::Duration) -> Self {
        Self {
            left: FE_REREADS_PER_SCAN,
            pause,
            halt,
        }
    }

    // A Stop during the pause is `Halted`; with no token nothing can cancel it.
    pub(super) fn pause(&self) -> Result<()> {
        match &self.halt {
            Some(h) => h.wait(self.pause),
            None => crate::halt::Halt::new().wait(self.pause),
        }
    }
}

// Sends every read as a recovery read (FUA on re-reads, past the drive cache) and notes a
// failed read and whether its sense is the wedge family, so a parse failure is not re-read.
struct RecoveryReads<'a> {
    inner: &'a mut dyn SectorSource,
    fua: bool,
    read_failed: bool,
    wedged: bool,
}

impl<'a> RecoveryReads<'a> {
    fn new(inner: &'a mut dyn SectorSource, fua: bool) -> Self {
        Self {
            inner,
            fua,
            read_failed: false,
            wedged: false,
        }
    }
}

impl SectorSource for RecoveryReads<'_> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }
    fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], _r: bool) -> Result<usize> {
        let got = self.inner.read_sectors_fua(lba, n, buf, true, self.fua);
        if let Err(e) = &got
            && !matches!(e, Error::Halted)
        {
            self.read_failed = true;
            self.wedged |= e.scsi_sense().is_some_and(|s| {
                crate::scsi::SenseFamily::from_sense_key(s.sense_key).is_wedge_family()
            });
        }
        got
    }
    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }
    fn random_access(&self) -> bool {
        self.inner.random_access()
    }
}

// A read fault a re-read may clear: not a dead transport, a gone source or an image's end.
fn rereadable(e: &Error) -> bool {
    !(e.is_scsi_transport_failure()
        || e.is_source_terminated()
        || matches!(e, Error::Halted | Error::ImageEndsBeforeRead { .. }))
}

// A File Entry's extents. A media read fault gets up to FE_REREADS_PER_FILE recovery+FUA
// re-reads from the scan's budget, each after a Stop-aware pause; wedge-family sense
// (HARDWARE ERROR / ILLEGAL REQUEST, the BU40N fast-fail state) gets none.
fn file_entry_extents(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    icb: u32,
    rereads: &mut FeRereads,
    aed_sectors: &mut u32,
) -> Result<Vec<udf::AbsExtent>> {
    // Each try's continuation blocks are charged to the walk, failed tries too.
    let mut extents = |r: &mut dyn SectorSource| {
        let mut aeds = Vec::new();
        let got = udf_fs.extents_abs_noting(r, icb, &mut aeds);
        *aed_sectors = aed_sectors.saturating_add(aeds.len() as u32);
        got
    };
    let mut first = RecoveryReads::new(reader, false);
    let mut err = match extents(&mut first) {
        Ok(exts) => return Ok(exts),
        Err(e) if !first.read_failed || first.wedged || !rereadable(&e) => return Err(e),
        Err(e) => e,
    };
    for _ in 0..FE_REREADS_PER_FILE {
        if rereads.left == 0 {
            break;
        }
        rereads.left -= 1;
        tracing::info!(target: "freemkv::scan", icb, error = %err, "File Entry read failed; re-reading");
        rereads.pause()?;
        let mut again = RecoveryReads::new(reader, true);
        match extents(&mut again) {
            Ok(exts) => return Ok(exts),
            Err(e) if !again.read_failed || again.wedged || !rereadable(&e) => return Err(e),
            Err(e) => err = e,
        }
    }
    Err(err)
}

// A stream file whose extents are not known. §3.7 Note: "PC Host shall decrypt bus-encrypted
// Clip AV stream file"; unlocated, this one cannot be, so image outputs must refuse it.
fn record_unmapped(out: &mut StreamScan, path: String, icb: u32, err: &Error) {
    use crate::sector::bus_removal::MAX_NAMED_UNMAPPED;
    // Every entry is kept, as extraction goes by its File Entry; name and log are bounded.
    let path = match out.unmapped.len() {
        n if n < MAX_NAMED_UNMAPPED => {
            tracing::warn!(
                target: "freemkv::scan",
                file = %path,
                code = err.code(),
                error = %err,
                "stream file's File Entry unreadable; its sectors cannot be de-bussed"
            );
            path
        }
        n => {
            if n == MAX_NAMED_UNMAPPED {
                tracing::warn!(
                    target: "freemkv::scan",
                    named = n,
                    "more stream files cannot be de-bussed; not named one by one"
                );
            }
            "/BDMV/STREAM/*".to_string()
        }
    };
    let lost = crate::sector::bus_removal::UnmappedStreamFile::new;
    out.unmapped.push(lost(path, icb, err));
}

// The whole-disc bus map: every stream file, plus title extents no stream file
// covers as content of unknown unit alignment (always de-bussed).
pub(super) fn bus_map(
    files: StreamFiles,
    titles: &[DiscTitle],
) -> crate::sector::bus_removal::BusMap {
    let unknown: Vec<(u32, u32)> = titles
        .iter()
        .flat_map(|t| &t.extents)
        .map(|e| (e.start_lba, e.sector_count))
        .collect();
    crate::sector::bus_removal::BusMap::new(files, &unknown)
}

impl Disc {
    /// The AACS stream files' sectors (every file under `/BDMV/STREAM`: m2ts,
    /// SSIF, fmts) as sorted, merged `(start_lba, sector_count)` ranges — the
    /// whole-disc encrypted-content map, unlike the title-only
    /// [`Self::encrypted_content_ranges`]. Reads the UDF tree from `reader`.
    ///
    /// Fails closed with [`Error::BusStreamUnmapped`], naming them, when any stream file's
    /// extents cannot be read or the folder's own list is cut short: a map that silently
    /// omits a file is not this map.
    pub fn stream_content_ranges(reader: &mut dyn SectorSource) -> Result<Vec<(u32, u32)>> {
        let mut buffered = udf::BufferedSectorReader::new(reader, DEFAULT_BATCH_SECTORS_OPTICAL);
        let udf_fs = udf::read_filesystem_buffered(&mut buffered, 0)?;
        let mut reads = ScanReads::buffered(&mut buffered);
        let scan = Self::stream_file_extents(&mut reads, &udf_fs, FeRereads::new(None));
        let mut scan = reads.verdict(scan)?;
        note_hidden_streams(&udf_fs, &mut scan);
        crate::sector::bus_removal::unmapped_error(&scan.unmapped)?;
        Ok(crate::sector::bus_removal::BusMap::new(scan.files, &[]).covered_ranges())
    }

    /// The sectors a staged image for an MKV rip of `titles` (indices into
    /// [`Self::titles`]) needs: everything outside `/BDMV/STREAM` (UDF structures,
    /// nav, AACS files) plus those titles' extents, sorted and merged. Reads the UDF
    /// tree from `reader`.
    ///
    /// None of it is bus-encrypted once read through a scanned drive: nav and UDF carry
    /// BEF=0 (AACS BD Pre-recorded 0.953 §3.7), and every title extent is in the bus
    /// map. So the image holds no bus-encrypted byte even when a stream file is unmapped.
    /// Per spec; do not change without a spec citation proving otherwise.
    pub fn mkv_staging_ranges(
        &self,
        reader: &mut dyn SectorSource,
        titles: &[usize],
    ) -> Result<Vec<(u32, u32)>> {
        let mut buffered = udf::BufferedSectorReader::new(reader, DEFAULT_BATCH_SECTORS_OPTICAL);
        let udf_fs = udf::read_filesystem_buffered(&mut buffered, self.capacity_sectors)?;
        // A sector that hangs the drive is damage here as in the rest of a scan.
        let mut reads = ScanReads::buffered(&mut buffered);
        let ranges = udf_fs.non_stream_ranges(&mut reads);
        let mut ranges = reads.verdict(ranges)?;
        for &i in titles {
            let t = self.titles.get(i).ok_or(Error::DiscTitleRange {
                index: i,
                count: self.titles.len(),
            })?;
            ranges.extend(t.extents.iter().map(|e| (e.start_lba, e.sector_count)));
        }
        ranges.retain(|&(_, n)| n > 0);
        ranges.sort_by_key(|r| r.0);
        Ok(crate::udf::merge_ranges(&ranges))
    }

    // The stream files a live scan's bus map needs. `debus` = the cert route installs a
    // host-key de-bus stage; otherwise the map de-busses nothing, so skip the tree walk.
    pub(super) fn bus_stream_files(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        debus: bool,
        rereads: FeRereads,
    ) -> Result<StreamScan> {
        if !debus {
            return Ok(StreamScan::default());
        }
        let mut scan = Self::stream_file_extents(reader, udf_fs, rereads)?;
        note_hidden_streams(udf_fs, &mut scan);
        Ok(scan)
    }

    /// Extents, in file order, of every file under /BDMV/STREAM (the AACS Clip AV
    /// stream files); an unrecorded extent is a `None` hole that keeps file offsets.
    ///
    /// A file whose extents cannot be read is recorded in `unmapped` (its sectors stay
    /// bus-encrypted, so whole-disc images must refuse it) and the walk goes on; a Stop or
    /// a lost source ends it. An embedded file (§3.10.1) holds no Aligned Unit: skipped.
    /// Per spec; do not change without a spec citation proving otherwise.
    pub(crate) fn stream_file_extents(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        mut rereads: FeRereads,
    ) -> Result<StreamScan> {
        let mut out = StreamScan::default();
        let mut seen = std::collections::HashSet::new();
        let mut total = 0usize;
        let mut aed_sectors = 0u32;
        let mut stack: Vec<(&udf::DirEntry, String)> = udf_fs
            .find_dir("/BDMV/STREAM")
            .map(|d| (d, "/BDMV/STREAM".to_string()))
            .into_iter()
            .collect();
        while let Some((dir, dir_path)) = stack.pop() {
            for e in &dir.entries {
                let path = format!("{dir_path}/{}", e.name);
                if e.is_dir {
                    stack.push((e, path));
                    continue;
                }
                // Entries can share one File Entry: read and map it once.
                if !seen.insert(e.meta_lba) {
                    continue;
                }
                // Past either cap every later file is recorded without a read.
                let capped =
                    total > udf::MAX_STREAM_EXTENTS || aed_sectors > udf::MAX_TOTAL_DIR_SECTORS;
                let read = if capped {
                    Err(Error::UdfAdChainTooLong)
                } else {
                    file_entry_extents(reader, udf_fs, e.meta_lba, &mut rereads, &mut aed_sectors)
                };
                match read {
                    Ok(exts) => {
                        total += exts.len();
                        if total > udf::MAX_STREAM_EXTENTS {
                            let err = Error::UdfAdChainTooLong;
                            record_unmapped(&mut out, path, e.meta_lba, &err);
                        } else {
                            out.files.push(
                                exts.iter()
                                    .filter(|x| x.len > 0)
                                    .map(|x| {
                                        let n = (x.len as u64).div_ceil(SECTOR_BYTES_U64) as u32;
                                        (x.recorded.then_some(x.lba), n)
                                    })
                                    .collect(),
                            );
                        }
                    }
                    // §3.10.1: "The total size of an Aligned Unit is 6144 bytes, which is
                    // equal to the size of 3 logical sectors." Embedded data holds none.
                    Err(Error::UdfEmbeddedData) => tracing::debug!(
                        target: "freemkv::scan",
                        file = %path,
                        "embedded stream file: no Aligned Unit to de-bus"
                    ),
                    // A Stop or a lost source, not a disc fault: end the walk, record nothing.
                    Err(e @ (Error::Halted | Error::SourceTerminated)) => return Err(e),
                    Err(err) => record_unmapped(&mut out, path, e.meta_lba, &err),
                }
            }
        }
        Ok(out)
    }

    /// Wire the SINGLE AACS bus-removal de-bus point onto `session` from a
    /// completed handshake. The cert-route Read Data Key (`bus_key`, `None` on
    /// the firmware/vendor route) picks the `BusStage`; the stream-file bus map
    /// gates it. ALWAYS install the map even when empty: no map means "de-bus
    /// every sector", an empty map means "de-bus none" — so a host-key disc with
    /// no stream files fails SAFE (untouched) instead of de-bussing clear UDF/nav
    /// bytes to garbage.
    pub(crate) fn wire_bus_removal(
        session: &mut Drive,
        bus_key: Option<[u8; 16]>,
        map: crate::sector::bus_removal::BusMap,
    ) {
        session.set_bus_stage(crate::sector::bus_removal::BusStage::from_read_data_key(
            bus_key,
        ));
        session.set_bus_map(std::sync::Arc::new(map));
    }
}
