//! Allocation extents: the metadata block map, and reading the extent list a File Entry
//! records, continuation blocks included.

use super::{UdfFs, read_sector};
use crate::bytes::{le16, le32, le64};
use crate::consts::SECTOR_BYTES;
use crate::error::{Error, Result};
use crate::sector::SectorSource;

/// Metadata-partition block → absolute sector, through the Metadata File's extents
/// `(abs_start, sectors)` in file order; the last extent is open-ended.
#[derive(Debug, Clone)]
pub(crate) struct MetaMap(pub(super) Vec<(u32, u32)>);

impl MetaMap {
    /// One open-ended extent: the metadata partition is contiguous from `start`.
    pub(crate) fn contiguous(start: u32) -> Self {
        Self(vec![(start, 0)])
    }

    pub(super) fn start(&self) -> u32 {
        self.0.first().map_or(0, |e| e.0)
    }

    // A write target must be backed by recorded sectors, including in the last extent.
    pub(super) fn to_abs_bounded(&self, mut rel: u32) -> Result<u32> {
        for &(start, sectors) in &self.0 {
            if rel < sectors {
                return start.checked_add(rel).ok_or(Error::unread(start));
            }
            rel -= sectors;
        }
        Err(Error::unread(self.start()))
    }

    pub(super) fn to_abs(&self, rel: u32) -> Result<u32> {
        let mut rel = rel;
        let last = self.0.len().saturating_sub(1);
        for (i, &(start, n)) in self.0.iter().enumerate() {
            if rel < n || i == last {
                return start.checked_add(rel).ok_or(Error::unread(start));
            }
            rel -= n;
        }
        Err(Error::unread(0u64))
    }
}

/// One allocation extent of a file, as recorded in its ICB.
///
/// `recorded` distinguishes the two extent types (ECMA-167 4/14.14.1.1):
/// type 0 — recorded and allocated: `len` bytes of real data live at `lba`.
/// Type 1 — allocated but NOT recorded: the space belongs to the file's byte
/// space but nothing was written, so its contents are zeros; `lba` is where
/// the space is allocated, not where readable data lives. Dropping a type-1
/// descriptor would slide later extents' data down, corrupting the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IcbExtent {
    /// Partition-relative LBA of the extent.
    pub(super) lba: u32,
    /// Declared length of the extent in bytes.
    pub(super) len: u32,
    /// `false` for an ECMA-167 4/14.14.1.1 type-1 (allocated, not recorded)
    /// extent, whose bytes are logically zeros and must not be read off media.
    pub(super) recorded: bool,
}

// [`IcbExtent`] with the partition offset applied to an absolute disc LBA.
// `recorded` travels with it: unrecorded means emit `len` zeros, don't read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// pub(crate): only reached via internal `extents_abs_at`; the crate's public
// surface is Drive/Disc/ScanOptions/input()/output()/numeric errors.
pub(crate) struct AbsExtent {
    /// Absolute disc LBA of the extent.
    pub lba: u32,
    /// Declared length of the extent in bytes.
    pub len: u32,
    /// `false` for an ECMA-167 4/14.14.1.1 type-1 (allocated, not recorded)
    /// extent — see [`IcbExtent::recorded`].
    pub recorded: bool,
}

// Blocks of allocation descriptors followed for one file or folder.
const MAX_AD_BLOCKS: usize = 256;

// The sector of a File Entry (tag 261) or an Extended File Entry (266: UDF 2.50, used by BD-ROM),
// whatever it turned out to hold.
pub(super) struct FileEntry {
    pub(super) abs: u32,
    pub(super) icb: [u8; SECTOR_BYTES],
}

impl FileEntry {
    pub(super) fn read(reader: &mut dyn SectorSource, abs: u32) -> Result<Self> {
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, abs, &mut icb)?;
        Ok(Self { abs, icb })
    }

    pub(super) fn tag(&self) -> u16 {
        le16(&self.icb, 0)
    }

    pub(super) fn is_entry(&self) -> bool {
        matches!(self.tag(), 261 | 266)
    }

    // ECMA-167 4/14.6.8 ICB Tag flags: Uint16 at offset 34, low 3 bits pick 0=short_ad,
    // 1=long_ad, 2=extended_ad, 3=EMBEDDED (the file's or folder's bytes in the entry itself).
    pub(super) fn embeds(&self) -> bool {
        self.icb[34] & 0x07 == 3
    }

    // The information length (ECMA-167 4/14.9, 4/14.17).
    pub(super) fn info_length(&self) -> u64 {
        le64(&self.icb, 56)
    }

    // Where the allocation-descriptor field starts and its length, as stated: L_EA and L_AD are
    // at 208 and 212 (4/14.17, tag 266) or at 168 and 172 (4/14.9), the field L_EA past them.
    pub(super) fn ads(&self) -> (usize, usize) {
        let at = if self.tag() == 266 { 208 } else { 168 };
        let word = |o: usize| le32(&self.icb, o) as usize;
        ((at + 8usize).saturating_add(word(at)), word(at + 4))
    }

    // That field's bytes. `Err` when this is no File Entry, or the field overruns the sector.
    pub(super) fn field(&self) -> Result<&[u8]> {
        let (at, len) = self.ads();
        let held = at.checked_add(len).and_then(|end| self.icb.get(at..end));
        (held.filter(|_| self.is_entry())).ok_or(Error::unread(self.abs))
    }

    // The list of extents the field starts. `seen` must come in empty: it is the loop guard, and
    // gets every continuation block read.
    pub(super) fn chain<'a>(&self, seen: &'a mut Vec<u32>) -> AdChain<'a> {
        let (at, left) = self.ads();
        let size = match self.icb[34] & 0x07 {
            1 => 16, // Long AD
            2 => 20, // Extended AD
            // Short AD. Anything else is reserved by 4/14.6.8; fall back to the
            // historical 8-byte stride rather than fail the whole title.
            _ => 8,
        };
        AdChain {
            block: self.icb,
            at,
            left,
            size,
            blocks: 1,
            seen,
            overran: false,
        }
    }
}

// The allocation descriptors of one file or folder, one at a time: the one walk over them.
pub(super) struct AdChain<'a> {
    block: [u8; SECTOR_BYTES],
    // The next descriptor in `block`, the bytes the list has left from there, and one's size.
    pub(super) at: usize,
    pub(super) left: usize,
    pub(super) size: usize,
    blocks: usize,
    seen: &'a mut Vec<u32>,
    // At the end: the list ran past its block without a terminator.
    pub(super) overran: bool,
}

impl AdChain<'_> {
    // The next extent, `None` at the end of the list. A type-3 descriptor ("next extent of
    // allocation descriptors") points at a block with the rest of them, never at data:
    // `continues` turns it into a sector, or refuses it, before it is read.
    pub(super) fn next_extent(
        &mut self,
        reader: &mut dyn SectorSource,
        mut continues: impl FnMut(u32) -> Result<u32>,
    ) -> Result<Option<IcbExtent>> {
        loop {
            let (off, held) = (self.at, self.left);
            let room = self.block.len().saturating_sub(off);
            if held.min(room) < self.size {
                self.overran = held > room;
                return Ok(None);
            }
            (self.at, self.left) = (off + self.size, held - self.size);
            let raw = le32(&self.block, off);
            let (kind, len) = (raw >> 30, raw & 0x3FFF_FFFF);
            // Any AD whose 30-bit length is 0 ends the list (ECMA-167 4/12), whatever
            // its type; continuation blocks' trailing zero padding stops here too.
            if len == 0 {
                self.overran = kind == 3 && held > room;
                return Ok(None);
            }
            // Short and Long ADs carry the extent LBA at off+4. Extended ADs (20 bytes) place
            // their extent_location lb_addr after three length fields, at off+12.
            let lba = le32(&self.block, off + if self.size == 20 { 12 } else { 4 });
            // Types 1/2 (ECMA-167 4/14.14.1.1) are sparse holes: no on-disc data, but the extent
            // occupies `len` bytes of file space, so it is KEPT, as not recorded.
            if kind != 3 {
                let recorded = kind == 0;
                return Ok(Some(IcbExtent { lba, len, recorded }));
            }
            let abs = continues(lba)?;
            (self.at, self.left) = read_aed(reader, abs, &mut self.block, self.seen)?;
            // Ending here instead would leave only PART of the file, which is worse than
            // failing: see the error's own documentation.
            self.blocks += 1;
            if self.blocks > MAX_AD_BLOCKS {
                return Err(Error::UdfAdChainTooLong);
            }
        }
    }
}

impl UdfFs {
    // Returns the file's first RECORDED extent (not extents.first(), which may be an unrecorded
    // type-1 hole).
    pub(super) fn read_icb_extent(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<IcbExtent> {
        let extents = self.read_icb_extents(reader, meta_lba)?;
        extents
            .iter()
            .find(|e| e.recorded)
            .copied()
            // Diagnostic sector only: 0 where a crafted `meta_lba` overflows.
            .ok_or(Error::unread(self.meta_to_abs(meta_lba).unwrap_or(0)))
    }

    // If this ICB embeds its data inline (ICB Tag flags low 3 bits == 3), return those bytes;
    // `Ok(None)` for the normal extent-backed case.
    pub(super) fn read_inline_data(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        let entry = FileEntry::read(reader, self.meta_to_abs(meta_lba)?)?;
        if !entry.is_entry() || !entry.embeds() {
            return Ok(None);
        }
        // For an embedded file the allocation-descriptor field holds the data itself.
        Ok(Some(entry.field()?.to_vec()))
    }

    // Read ALL allocation extents for a file from its ICB, in file order,
    // including multi-block continuation (extent_type 3) descriptors.
    // Unrecorded (type-1) extents are returned too — see [`IcbExtent`].
    pub(super) fn read_icb_extents(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Vec<IcbExtent>> {
        self.read_icb_extents_noting(reader, meta_lba, &mut Vec::new())
    }

    // [`Self::read_icb_extents`], also listing the continuation blocks it read in `seen_aeds`,
    // which must come in empty: it is the chain's loop guard.
    pub(super) fn read_icb_extents_noting(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
        seen_aeds: &mut Vec<u32>,
    ) -> Result<Vec<IcbExtent>> {
        let entry = FileEntry::read(reader, self.meta_to_abs(meta_lba)?)?;
        let field = entry.field()?;
        // EMBEDDED data is file content, not ADs; misreading it as (length, LBA) pairs
        // manufactures bogus extents a rip emits as stream data at rc=0, so this must ERROR.
        // Only tiny files use it (2 KiB cap, e.g. AACS keys).
        if entry.embeds() {
            // ...except a zero-length file, legally encodable as embedded-with-nothing:
            // no extents and no content, so the empty list.
            return match field {
                [] => Ok(Vec::new()),
                _ => Err(Error::UdfEmbeddedData),
            };
        }
        let mut chain = entry.chain(seen_aeds);
        let mut extents = Vec::new();
        while let Some(extent) = chain.next_extent(reader, |rel| self.meta_to_abs(rel))? {
            extents.push(extent);
        }
        Ok(extents)
    }

    /// If the ICB at `meta_lba` stores its data inline (embedded, AD type 3),
    /// return the embedded bytes; `Ok(None)` for the normal extent-backed case.
    /// Public wrapper over `read_inline_data` so the
    /// per-file tree extractor can honor inline nav files without re-walking a
    /// path. The caller trims to the entry's declared `size`.
    pub(crate) fn inline_data_at(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.read_inline_data(reader, meta_lba)
    }

    // The size the File Entry at `meta_lba` states. `Err` for a bad tag, which the listing
    // shows as size 0.
    pub(crate) fn file_size_at(&self, reader: &mut dyn SectorSource, meta_lba: u32) -> Result<u64> {
        let entry = FileEntry::read(reader, self.meta_to_abs(meta_lba)?)?;
        match entry.is_entry() {
            true => Ok(entry.info_length()),
            false => Err(Error::unread(entry.abs)),
        }
    }

    // Absolute disc extents (absolute_lba, byte_length) for the ICB at meta_lba, keyed by ICB
    // LBA rather than path. Unrecorded extents are kept but flagged.
    pub(crate) fn extents_abs_at(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Vec<AbsExtent>> {
        self.extents_abs_noting(reader, meta_lba, &mut Vec::new())
    }

    // [`Self::extents_abs_at`], also listing the continuation blocks it read.
    pub(crate) fn extents_abs_noting(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<AbsExtent>> {
        let alloc = self.read_icb_extents_noting(reader, meta_lba, aeds)?;
        let mut out = Vec::with_capacity(alloc.len());
        for ext in alloc {
            let abs = self
                .partition_start
                .checked_add(ext.lba)
                .ok_or(Error::unread(self.partition_start))?;
            out.push(AbsExtent {
                lba: abs,
                len: ext.len,
                recorded: ext.recorded,
            });
        }
        Ok(out)
    }
}

// Load the continuation block a type-3 AD points at: an Allocation Extent Descriptor
// (ECMA-167 4/14.5, tag 258, L_AD @20, ADs from 24). Returns (ad_start, ad_bytes).
// A revisited, non-AED or overrunning block is an unfollowable chain (UdfAdChainTooLong).
fn read_aed(
    reader: &mut dyn SectorSource,
    abs: u32,
    block: &mut [u8; SECTOR_BYTES],
    seen: &mut Vec<u32>,
) -> Result<(usize, usize)> {
    if seen.contains(&abs) {
        return Err(Error::UdfAdChainTooLong);
    }
    seen.push(abs);
    read_sector(reader, abs, block)?;
    let l_ad = le32(block, 20) as usize;
    if le16(block, 0) != 258 || l_ad > block.len() - 24 {
        return Err(Error::UdfAdChainTooLong);
    }
    Ok((24, l_ad))
}
