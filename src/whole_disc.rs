//! The pieces of the whole-disc decrypting reader
//! ([`KeyRing::whole_disc_reader`](crate::keys::KeyRing::whole_disc_reader))
//! behind every decrypted disc/image → ISO copy, so the GUI, the CLI and the image path
//! share one set of rules. AACS content is every content file (`/BDMV/STREAM`, HD DVD
//! `/HVDVD_TS/*.EVO`), not just the kept titles. Reads follow each file's own 3-sector
//! unit grid ([`UnitAligned`]).

use crate::error::{Error, Result};
use crate::keys::evidence::fatal_read_of;
use crate::sector::{DecryptingSectorSource, SectorSource};

/// Sectors in one AACS aligned unit (6144 bytes).
pub(crate) const UNIT: u64 =
    (crate::aacs::content::ALIGNED_UNIT_LEN / crate::consts::SECTOR_BYTES) as u64;

/// Largest scratch a [`UnitAligned`] keeps between reads: one full batch widened by a unit,
/// which every batch over a file off the batches' grid needs. A larger one is freed.
const SCRATCH_KEEP_BYTES: usize = (crate::sector::read_stage::READ_BATCH_SECTORS as usize
    + UNIT as usize)
    * crate::consts::SECTOR_BYTES;

/// Units probed per unplayed content file: its first unit, then evenly across it.
const PROBES: u64 = 32;

/// The decrypting reader a whole-disc copy reads through.
pub type PreparedReader<S> = UnitAligned<DecryptingSectorSource<S>>;
/// Compatibility name for the prepared reader used by image copies.
pub type WholeDiscReader<S> = PreparedReader<S>;

mod image_names;
pub use image_names::{
    DecryptedNames, ImageNames, Masked, NamesKept, check_image_names, plan_image_names,
};

// A decrypted copy renames its root `AACS` folder to `SCAA` (same length, so no sector or
// layout moves); every AACS file inside stays byte for byte as the disc has it. With no
// `AACS` folder, libaacs/libbluray (VLC) don't treat the decrypted copy as encrypted.
pub(crate) const DECRYPTED_NAME_RULES: &[crate::udf::NameRule] = &[crate::udf::NameRule {
    dir: "/",
    from: "AACS",
    to: "SCAA",
}];

// A Stop, a dead bus or a gone source ends the copy; it is not damaged metadata.
pub(crate) fn fatal(e: &Error) -> bool {
    matches!(e, Error::Halted) || e.is_scsi_transport_failure() || e.is_source_terminated()
}

pub(crate) fn prepare_decrypted_names<S: SectorSource>(
    mut reader: PreparedReader<S>,
    require_udf: bool,
    capacity: u32,
    halt: Option<&crate::halt::Halt>,
) -> Result<PreparedReader<S>> {
    reader.decrypted_names = true;
    // Clear/CSS readers also accept generic sector sources. Only a known positive
    // capacity can rule out the anchor at LBA 256; zero means unknown.
    if !require_udf && matches!(reader.capacity_sectors(), 1..=256) {
        return Ok(reader);
    }
    // A sector that hangs the drive is damage here too: the copy goes on without the rename.
    let mut reads = crate::disc::ScanReads::new(&mut reader).with_halt(halt);
    let plan = crate::udf::read_name_patches(&mut reads, DECRYPTED_NAME_RULES);
    let plan = reads.verdict(plan);
    // An image's failed read is one bad range; a drive's is a dead bus.
    let plan = match plan {
        Ok(Some(plan)) => plan,
        Ok(None) if !require_udf => return Ok(reader),
        // Renaming takes no backup structures: an image that mounts only by one keeps its names.
        Ok(None) => {
            let mut reads = crate::disc::ScanReads::new(&mut reader).with_halt(halt);
            let mounted = crate::udf::read_filesystem_sized(&mut reads, capacity);
            let mounted = reads.verdict(mounted);
            match mounted {
                Err(e) if fatal_read_of(&reader, &e) || matches!(e, Error::UdfNotFilesystem) => {
                    return Err(e);
                }
                // As a damaged primary mount below: copy without the rename.
                Err(e) => {
                    tracing::warn!(
                        target: "freemkv::udf",
                        code = e.code(),
                        "decrypted-name rename skipped; the filesystem does not mount by its backup structures either"
                    );
                    return Ok(reader);
                }
                Ok(_) => {
                    tracing::warn!(
                        target: "freemkv::udf",
                        "decrypted-name rename skipped; the filesystem mounts only by its backup structures"
                    );
                    return Ok(reader);
                }
            }
        }
        Err(e) if fatal_read_of(&reader, &e) => return Err(e),
        // Damaged or unexpected metadata: copy without the rename, as 1.8.4 did.
        Err(e) => {
            tracing::warn!(
                target: "freemkv::udf",
                code = e.code(),
                "decrypted-name rename skipped; image keeps its original names"
            );
            return Ok(reader);
        }
    };
    // Mirror fills are whole-sector writes; a read view only patches bytes.
    if !plan.fills.is_empty() {
        tracing::warn!(
            target: "freemkv::udf",
            sector = plan.fills[0].0,
            "decrypted-name rename skipped; the metadata mirror needs rebuilding"
        );
        return Ok(reader);
    }
    Ok(reader.with_name_patches(plan.patches))
}

// Compose a selected clear/CSS sector input using the same prepared-reader contract.
// Called before prefetch/demux; output adapters receive no decryption configuration.
pub(crate) fn prepare_title<S: SectorSource>(
    mut reader: S,
    extents: &[crate::disc::Extent],
    mut keys: crate::decrypt::DecryptKeys,
    policy: crate::sector::read_stage::ReadPolicy,
    format: crate::disc::ContentFormat,
    raw: bool,
    ctx: &crate::ctx::Ctx,
) -> Result<PreparedReader<S>> {
    crate::css::resolve_dvd_title_key(
        &mut reader,
        extents,
        &mut keys,
        policy.batch(),
        format,
        raw,
        Some(&ctx.halt),
    )?;
    if raw {
        keys = crate::decrypt::DecryptKeys::None;
    }
    // A DVD title with no key had a clear sample, which proves nothing past it; any other
    // program stream still keyless here must be clear, as nothing else would say it is not.
    let keyless = !raw && matches!(keys, crate::decrypt::DecryptKeys::None);
    let mut stage = DecryptingSectorSource::new(reader, keys);
    if keyless && format == crate::disc::ContentFormat::DvdPs {
        stage.watch_title_css(extents, policy.batch(), &ctx.halt);
    }
    if keyless && format == crate::disc::ContentFormat::MpegPs {
        stage.refuse_aacs_packs();
    }
    Ok(UnitAligned::new(stage, Vec::new()).with_policy(policy))
}

/// The whole-disc reader for a raw (`--raw`) copy. It never decrypts: AACS ciphertext and
/// CSS-scrambled sectors pass through byte for byte. A decrypting copy reads through
/// [`KeyRing::whole_disc_reader`](crate::keys::KeyRing::whole_disc_reader).
pub fn raw_whole_disc_reader<S: SectorSource>(reader: S) -> WholeDiscReader<S> {
    UnitAligned::new(
        DecryptingSectorSource::new(reader, crate::decrypt::DecryptKeys::None),
        Vec::new(),
    )
}

// The File Entry sector of a folder of AACS content that is cut short, so stream files may be
// missing from the list. SSIF may be: it re-lists the sectors of the m2ts files.
pub(crate) fn hidden_streams(fs: &crate::udf::UdfFs) -> Option<u32> {
    let Some(top) = fs
        .find_dir("/BDMV/STREAM")
        .or_else(|| fs.find_dir("/HVDVD_TS"))
    else {
        // The content folder itself may be what the damage hides.
        let bdmv = fs.find_dir("/BDMV").and_then(|d| fs.cut_short(d));
        return bdmv.or_else(|| fs.cut_short(&fs.root));
    };
    let mut stack = vec![top];
    while let Some(dir) = stack.pop() {
        if let Some(sector) = fs.cut_short(dir) {
            return Some(sector);
        }
        let subs = dir.entries.iter().filter(|e| e.is_dir);
        stack.extend(subs.filter(|e| !e.name.eq_ignore_ascii_case("SSIF")));
    }
    None
}

// Every AACS content file's extents in `fs`, contiguous ones joined: `/BDMV/STREAM` (m2ts before
// SSIF, which re-lists them) else HD DVD `/HVDVD_TS/*.EVO`. An unmappable file fails loud (it
// would ship as ciphertext); a shared File Entry counts once, an embedded file is skipped.
pub(crate) fn content_files_in(
    fs: &crate::udf::UdfFs,
    reader: &mut dyn SectorSource,
) -> Result<Vec<Vec<(u32, u32)>>> {
    content_files_noting(fs, reader, None)
}

// [`content_files_in`]; with `unread`, a file whose extents cannot be read is left out and the
// sector at fault noted there.
pub(crate) fn content_files_noting(
    fs: &crate::udf::UdfFs,
    reader: &mut dyn SectorSource,
    mut unread: Option<&mut Option<u32>>,
) -> Result<Vec<Vec<(u32, u32)>>> {
    let (top, evo_only) = if fs.find_dir("/BDMV/STREAM").is_some() {
        ("/BDMV/STREAM", false)
    } else if fs.find_dir("/HVDVD_TS").is_some() {
        ("/HVDVD_TS", true)
    } else {
        return Ok(Vec::new());
    };
    // One per File Entry, the first in reading order: (in SSIF, path, position in the walk, entry).
    let mut found: std::collections::HashMap<u32, (bool, String, usize, &crate::udf::DirEntry)> =
        std::collections::HashMap::new();
    let mut walked = 0usize;
    let mut stack: Vec<_> = fs
        .find_dir(top)
        .map(|d| (top.to_string(), d))
        .into_iter()
        .collect();
    while let Some((dir, entry)) = stack.pop() {
        for e in &entry.entries {
            let path = format!("{dir}/{}", e.name);
            if e.is_dir {
                stack.push((path, e));
            } else if !evo_only || e.name.to_ascii_uppercase().ends_with(".EVO") {
                // Entries can share one File Entry: its sectors are one file.
                let key = (
                    path.to_ascii_uppercase().contains("/SSIF/"),
                    path,
                    walked,
                    e,
                );
                walked += 1;
                match found.entry(e.meta_lba) {
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        slot.insert(key);
                    }
                    std::collections::hash_map::Entry::Occupied(mut slot) => {
                        let known = slot.get();
                        if (key.0, &key.1) < (known.0, &known.1) {
                            slot.insert(key);
                        }
                    }
                }
            }
        }
    }
    let mut found: Vec<_> = found.into_values().collect();
    found.sort_unstable_by(|a, b| (a.0, &a.1, a.2).cmp(&(b.0, &b.1, b.2)));
    let mut files = Vec::new();
    let mut total = 0usize;
    let mut aed_sectors = 0u32;
    for (_, path, _, entry) in found {
        let mut aeds = Vec::new();
        let read = fs.entry_extents_noting(reader, entry, &path, &mut aeds);
        if let Err(e) = &read
            && fatal(e)
        {
            return read.map(|_| Vec::new());
        }
        // Entries can share one descriptor chain: the walk's reads are capped, not only its list.
        fs.charge_aeds(&mut aed_sectors, aeds.len())?;
        let spans = match read {
            Ok(spans) => spans,
            // Data inside the File Entry holds no Aligned Unit, so nothing is encrypted.
            Err(Error::UdfEmbeddedData) => {
                tracing::debug!(target: "freemkv::keys", file = %path.escape_debug(), "embedded content file skipped");
                continue;
            }
            Err(e) => {
                let Some(unread) = unread.as_deref_mut() else {
                    return Err(e);
                };
                let sector = match &e {
                    Error::DiscRead { sector, .. } => u32::try_from(*sector).ok(),
                    _ => None,
                };
                let sector = sector.unwrap_or_else(|| fs.metadata_start());
                tracing::warn!(target: "freemkv::keys", file = %path.escape_debug(), sector, error_code = e.code(), "a content file cannot be located");
                unread.get_or_insert(sector);
                continue;
            }
        };
        let mut extents: Vec<(u32, u32)> = Vec::new();
        for (lba, n) in spans {
            push_extent(&mut extents, lba, n);
        }
        total += extents.len();
        if total > crate::udf::MAX_STREAM_EXTENTS {
            return Err(Error::DiscRead {
                sector: u64::from(fs.metadata_start()),
                status: None,
                sense: None,
            });
        }
        if !extents.is_empty() {
            files.push(extents);
        }
    }
    Ok(files)
}

// Append `(lba, n)`, joining it to a contiguous last extent unless the count would overflow.
fn push_extent(extents: &mut Vec<(u32, u32)>, lba: u32, n: u32) {
    if n == 0 {
        return;
    }
    let joined = extents.last_mut().and_then(|last| {
        let sum = last.1.checked_add(n)?;
        (last.0 as u64 + last.1 as u64 == lba as u64).then(|| last.1 = sum)
    });
    if joined.is_some() {
        return;
    }
    extents.push((lba, n));
}

/// A content extent `(start, count)` and the LBA its unit grid is anchored at: the
/// owning file's first sector, carried across extents by file offset.
pub(crate) type UnitSpan = (u32, u32, u64);

// The span holding `lba`, if any.
pub(crate) fn span_at(spans: &[UnitSpan], lba: u64) -> Option<UnitSpan> {
    let i = spans
        .partition_point(|&(s, _, _)| s as u64 <= lba)
        .checked_sub(1)?;
    let span = spans[i];
    (lba < span.0 as u64 + span.1 as u64).then_some(span)
}

// The first unit head at or after `lba` on the grid anchored at `anchor`.
pub(crate) fn unit_head(lba: u32, anchor: u64) -> u64 {
    lba as u64 + (UNIT - (lba as u64).saturating_sub(anchor) % UNIT) % UNIT
}

// Which of a piece's `units` to probe, in order: all of them when few, else the
// first unit, then `PROBES - 1` more spread evenly to the end.
pub(crate) fn probe_units(units: u64) -> Vec<u64> {
    if units <= PROBES {
        return (0..units).collect();
    }
    (0..PROBES).map(|p| units * p / PROBES).collect()
}

// `content` `(start, count)` ranges minus the sorted, disjoint `[start, end)` `keyed`
// ranges, as `[start, end)` pieces.
pub(crate) fn subtract_ranges(content: &[(u32, u32)], keyed: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    for &(start, count) in content {
        let end = start.saturating_add(count);
        let mut pos = start;
        for &(ks, ke) in keyed {
            if ke <= pos || ks >= end {
                continue;
            }
            if ks > pos {
                out.push((pos, ks));
            }
            pos = pos.max(ke);
        }
        if pos < end {
            out.push((pos, end));
        }
    }
    out
}

// Sort + coalesce overlapping/adjacent `(start, count)` ranges (the content gate's
// binary search needs them sorted and disjoint); empty ranges are dropped.
pub(crate) fn merge_ranges(mut ranges: Vec<(u32, u32)>) -> Vec<(u32, u32)> {
    ranges.retain(|&(_, count)| count > 0);
    ranges.sort_unstable();
    let mut out: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
    for (start, count) in ranges {
        let end = start as u64 + count as u64;
        if let Some(last) = out.last_mut() {
            let last_end = last.0 as u64 + last.1 as u64;
            if start as u64 <= last_end {
                let merged = last_end.max(end) - last.0 as u64;
                last.1 = u32::try_from(merged).unwrap_or(u32::MAX);
                continue;
            }
        }
        out.push((start, count));
    }
    out
}

/// Reads through `inner` on each content file's AACS unit grid: a read touching a span
/// is widened to whole units of that span. Sweep batches and patch's single-sector reads
/// are not unit multiples; `write_image` batches are, but sit on LBA 0's grid, which a file
/// need not share. A unit whose head lies outside its span fails loud, unless no key is held
/// and its sectors there are clear TS. A key set's reader also fails the head of a unit its
/// span cuts off when that head is flagged and not clear TS: it is ciphertext.
/// An image copy fails neither: it blanks and counts a cut-off part that is ciphertext.
pub struct UnitAligned<S> {
    inner: S,
    spans: Vec<UnitSpan>,
    name_patches: Vec<crate::udf::SectorBytePatch>,
    // Under the decrypted-name policy (`prepare_decrypted_names`), applied or not.
    decrypted_names: bool,
    // Only for a piece whose read widens past the caller's sectors; whole units go in place.
    scratch: Vec<u8>,
    policy: crate::sector::read_stage::ReadPolicy,
    unit: u64,
    // No key is held: a straddling unit whose sectors are clear TS passes as read.
    clear_straddles: bool,
    // The reader decrypts AACS: a cut-off unit's head must not pass as ciphertext.
    judge_heads: bool,
    // Set for an image copy: the part of a unit that an extent cuts off is blanked and counted
    // here when it is ciphertext, for no key can open it.
    cut_units: Option<crate::sector::deferred::Tally>,
    // The sector of a cut content folder, or of a stream file that cannot be located: sectors
    // outside `spans` may be unlisted ciphertext.
    pub(crate) hidden_streams: Option<u32>,
    // Sectors in a row an image lost to I/O errors, over all walks.
    pub(crate) host_lost: u32,
}

// Whether `read`, from a unit head, ends in part of a unit that is flagged and not clear TS.
fn ends_in_ciphertext(read: &[u8], unit: u64) -> bool {
    let head = &read[read.len() - read.len() % (unit as usize * crate::consts::SECTOR_BYTES)..];
    crate::aacs::content::aacs_unit_seed_encrypted(head, crate::disc::ContentFormat::BdTs)
        && !clear_ts_from(head, 0)
}

// Whether `data`, starting `at` bytes into its Aligned Unit, is clear TS: every source packet
// starting in it has its sync byte (KS-2), or is all zero.
fn clear_ts_from(data: &[u8], at: usize) -> bool {
    const PACKET: usize = crate::consts::BD_SOURCE_PACKET_BYTES;
    let first = (at.next_multiple_of(PACKET) - at).min(data.len());
    data[first..]
        .chunks(PACKET)
        .all(|p| p.get(4).is_none_or(|&b| b == 0x47) || p.iter().all(|&b| b == 0))
}

impl<S: SectorSource> UnitAligned<S> {
    pub(crate) fn new(inner: S, spans: Vec<UnitSpan>) -> Self {
        Self {
            inner,
            spans,
            name_patches: Vec::new(),
            decrypted_names: false,
            scratch: Vec::new(),
            unit: UNIT,
            clear_straddles: false,
            judge_heads: false,
            cut_units: None,
            hidden_streams: None,
            host_lost: 0,
            policy: crate::sector::read_stage::ReadPolicy::Recover {
                batch: crate::sector::read_stage::READ_BATCH_SECTORS as u16,
            },
        }
    }

    // Whether every one of the `sectors` at `lba` lies in a content span.
    pub(crate) fn covers(&self, lba: u32, sectors: u64) -> bool {
        let (mut at, end) = (u64::from(lba), u64::from(lba) + sectors);
        while at < end {
            let Some((s, n, _)) = span_at(&self.spans, at) else {
                return false;
            };
            at = u64::from(s) + u64::from(n);
        }
        true
    }

    pub(crate) fn with_unit_size(mut self, unit: u64) -> Self {
        self.unit = unit;
        self
    }

    pub(crate) fn with_clear_straddles(mut self, clear_straddles: bool) -> Self {
        self.clear_straddles = clear_straddles;
        self
    }

    pub(crate) fn with_judged_heads(mut self, judge_heads: bool) -> Self {
        self.judge_heads = judge_heads;
        self
    }

    pub(crate) fn with_cut_units(mut self, tally: Option<crate::sector::deferred::Tally>) -> Self {
        self.cut_units = tally;
        self
    }

    pub(crate) fn alignment(&self) -> u16 {
        if self.spans.is_empty() {
            1
        } else {
            self.unit as u16
        }
    }

    pub(crate) fn with_policy(mut self, policy: crate::sector::read_stage::ReadPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub(crate) fn with_name_patches(mut self, patches: Vec<crate::udf::SectorBytePatch>) -> Self {
        self.name_patches = patches;
        self
    }

    pub(crate) fn decrypted_names(&self) -> bool {
        self.decrypted_names
    }

    pub(crate) fn walk(
        &self,
        extents: Vec<crate::disc::Extent>,
        ctx: &crate::ctx::Ctx,
    ) -> Result<crate::sector::read_stage::ExtentWalk> {
        let mut walk = crate::sector::read_stage::ExtentWalk::new(
            extents,
            self.policy,
            self.alignment(),
            ctx,
        )?;
        walk.host_lost = self.host_lost;
        Ok(walk)
    }

    /// Where a block of sectors `[start, end)` should end so consecutive blocks tile each
    /// file's unit grid: `end` pulled back to its unit's head when that unit straddles it
    /// (else a bad sector there fails both neighbouring blocks). Never at or before `start`.
    pub fn unit_block_end(&self, start: u64, end: u64) -> u64 {
        match span_at(&self.spans, end) {
            Some((s, _, anchor)) if end > anchor => {
                let head = anchor + (end - anchor) / self.unit * self.unit;
                if head > start && head >= s as u64 {
                    head
                } else {
                    end
                }
            }
            _ => end,
        }
    }
}

impl<S: SectorSource> UnitAligned<crate::sector::DecryptingSectorSource<S>> {
    /// Damaged AACS units the decrypting reader blanked so far (see
    /// [`DecryptingSectorSource::blanked_units`](crate::sector::DecryptingSectorSource::blanked_units)).
    pub fn blanked_units(&self) -> u64 {
        self.inner.blanked_units()
    }

    pub(crate) fn blanked_bytes(&self) -> u64 {
        self.inner.blanked_bytes()
    }
    #[cfg(test)]
    pub(crate) fn inner(&self) -> &S {
        self.inner.inner()
    }
    pub(crate) fn observe(&mut self, ctx: &crate::ctx::Ctx) {
        self.inner.observe(ctx);
        if let Some(t) = self.cut_units.as_mut() {
            t.ctx = Some(ctx.clone());
        }
    }
    pub(crate) fn blanked_counter(&self) -> crate::sector::deferred::Blanked {
        self.inner.blanked_counter()
    }
}

impl<S: SectorSource> SectorSource for UnitAligned<S> {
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
        // Units blanked by a read that fails later are not counted: it is repeated.
        let hold = crate::sector::deferred::hold();
        let got = (|| -> Result<usize> {
            let end = lba as u64 + count as u64;
            let mut cur = lba as u64;
            while cur < end {
                let off = (cur - lba as u64) as usize * crate::consts::SECTOR_BYTES;
                let Some((s, n, anchor)) = span_at(&self.spans, cur) else {
                    // Outside every content span: a plain read up to the next span.
                    if let Some(sector) = self.hidden_streams {
                        return Err(Error::DiscRead {
                            sector: sector.into(),
                            status: None,
                            sense: None,
                        });
                    }
                    let i = self.spans.partition_point(|&(s, _, _)| s as u64 <= cur);
                    let next = self
                        .spans
                        .get(i)
                        .map_or(end, |&(s, _, _)| end.min(s as u64));
                    let want = (next - cur) as usize * crate::consts::SECTOR_BYTES;
                    self.inner.set_unit_base(cur as u32);
                    let got = self.inner.read_sectors_fua(
                        cur as u32,
                        (next - cur) as u16,
                        &mut buf[off..off + want],
                        recovery,
                        fua,
                    )?;
                    if got < want {
                        return Ok(off + got);
                    }
                    cur = next;
                    continue;
                };
                let (s, e) = (s as u64, s as u64 + n as u64);
                let a0 = anchor + (cur - anchor) / self.unit * self.unit;
                if let Some(tally) = self
                    .cut_units
                    .as_ref()
                    .filter(|_| a0 < s || a0 + self.unit > e)
                {
                    // The unit's part in this span, read whole so that every read judges it alike.
                    let (from, stop) = (a0.max(s), e.min(a0 + self.unit));
                    // Neither zero nor a sync byte, so that bytes not read never pass for clear.
                    let mut part =
                        vec![0xFFu8; (stop - from) as usize * crate::consts::SECTOR_BYTES];
                    self.inner.set_unit_base(from as u32);
                    let read = self.inner.read_sectors_fua(
                        from as u32,
                        (stop - from) as u16,
                        &mut part,
                        recovery,
                        fua,
                    );
                    let (got, lost) = match read {
                        // Refused for its flag alone: no key is tried on part of a unit. A part
                        // that starts inside a packet has no flag there: its sync bytes tell.
                        Err(Error::DecryptFailed) => {
                            let at = (from - a0) as usize * crate::consts::SECTOR_BYTES;
                            (part.len(), a0 >= s || !clear_ts_from(&part, at))
                        }
                        Err(e) => return Err(e),
                        Ok(got) if a0 < s => {
                            let at = (from - a0) as usize * crate::consts::SECTOR_BYTES;
                            (got, !clear_ts_from(&part[..got], at))
                        }
                        Ok(got) => (
                            got,
                            got == part.len() && ends_in_ciphertext(&part, self.unit),
                        ),
                    };
                    let next = end.min(stop);
                    let skip = (cur - from) as usize * crate::consts::SECTOR_BYTES;
                    let want = (next - cur) as usize * crate::consts::SECTOR_BYTES;
                    let have = got.saturating_sub(skip).min(want);
                    if lost {
                        part.fill(0);
                        tally.add(cur as u32, (have / crate::consts::SECTOR_BYTES) as u64);
                        tracing::warn!(target: "freemkv::decrypt", lba = cur, sectors = next - cur, "a unit split between two extents cannot be decrypted; it is zero-filled");
                    }
                    buf[off..off + have].copy_from_slice(&part[skip..skip + have]);
                    if have < want {
                        return Ok(off + have);
                    }
                    cur = next;
                    continue;
                }
                // With `cut_units` the part below stops at the last whole unit; the cut one is
                // read above.
                let e = match self.cut_units {
                    Some(_) => a0 + (e - a0) / self.unit * self.unit,
                    None => e,
                };
                if a0 < s {
                    // The unit straddles a non-contiguous extent boundary: undecryptable here.
                    if !self.clear_straddles {
                        return Err(Error::DecryptFailed);
                    }
                    // Its sectors in this span, read to be judged whole.
                    let stop = e.min(a0 + self.unit);
                    let mut tail = vec![0u8; (stop - cur) as usize * crate::consts::SECTOR_BYTES];
                    self.inner.set_unit_base(cur as u32);
                    let got = self.inner.read_sectors_fua(
                        cur as u32,
                        (stop - cur) as u16,
                        &mut tail,
                        recovery,
                        fua,
                    )?;
                    let at = (cur - a0) as usize * crate::consts::SECTOR_BYTES;
                    if !clear_ts_from(&tail[..got], at) {
                        return Err(Error::DecryptFailed);
                    }
                    let next = end.min(stop);
                    let want = (next - cur) as usize * crate::consts::SECTOR_BYTES;
                    let have = got.min(want);
                    buf[off..off + have].copy_from_slice(&tail[..have]);
                    if have < want {
                        return Ok(off + have);
                    }
                    cur = next;
                    continue;
                }
                // Capped so the widened read still fits one u16-count request.
                let piece_end = end
                    .min(e)
                    .min(a0 + (u16::MAX as u64 / self.unit - 1) * self.unit);
                let a1 = e.min(a0 + (piece_end - a0).div_ceil(self.unit) * self.unit);
                let len = (a1 - a0) as usize * crate::consts::SECTOR_BYTES;
                let want = (piece_end - cur) as usize * crate::consts::SECTOR_BYTES;
                self.inner.set_unit_base(a0 as u32);
                let have = if a0 == cur && a1 == piece_end {
                    // Already whole units: read in place, no copy.
                    let dst = &mut buf[off..off + len];
                    let got = self.inner.read_sectors_fua(
                        a0 as u32,
                        (a1 - a0) as u16,
                        dst,
                        recovery,
                        fua,
                    )?;
                    if self.judge_heads && got == len && ends_in_ciphertext(dst, self.unit) {
                        return Err(Error::DecryptFailed);
                    }
                    got.min(want)
                } else {
                    self.scratch.resize(len, 0);
                    let got = self.inner.read_sectors_fua(
                        a0 as u32,
                        (a1 - a0) as u16,
                        &mut self.scratch[..len],
                        recovery,
                        fua,
                    );
                    let skip = (cur - a0) as usize * crate::consts::SECTOR_BYTES;
                    let have = got
                        .as_ref()
                        .map_or(0, |&g| g.saturating_sub(skip).min(want));
                    buf[off..off + have].copy_from_slice(&self.scratch[skip..skip + have]);
                    let cut = self.judge_heads
                        && got.as_ref().is_ok_and(|&g| {
                            g == len && ends_in_ciphertext(&self.scratch[..g], self.unit)
                        });
                    // Kept for the next widened batch; a one-off wider read's is not.
                    if self.scratch.capacity() > SCRATCH_KEEP_BYTES {
                        self.scratch = Vec::new();
                    }
                    got?;
                    if cut {
                        return Err(Error::DecryptFailed);
                    }
                    have
                };
                if have < want {
                    return Ok(off + have);
                }
                cur = piece_end;
            }
            Ok(count as usize * crate::consts::SECTOR_BYTES)
        })()?;
        let end = lba as u64 + count as u64;
        if self
            .name_patches
            .iter()
            .any(|p| p.lba >= lba && (p.lba as u64) < end)
        {
            // A patch lands on decrypted bytes, so a deferred decrypt of this read runs first.
            crate::sector::deferred::settle(&mut buf[..got])?;
        }
        for patch in &self.name_patches {
            if patch.lba >= lba && (patch.lba as u64) < lba as u64 + count as u64 {
                let offset =
                    (patch.lba - lba) as usize * crate::consts::SECTOR_BYTES + patch.offset;
                if offset < got {
                    buf[offset] = patch.value;
                }
            }
        }
        hold.commit();
        Ok(got)
    }

    fn set_speed(&mut self, kbs: u16) {
        self.inner.set_speed(kbs)
    }
}

#[cfg(test)]
#[path = "whole_disc_tests.rs"]
mod tests;
