//! Allocation extents: the metadata block map, and reading the extent list a File Entry
//! records, continuation blocks included.

use super::{UdfFs, read_sector};
use crate::bytes::{le16, le32, le64};
use crate::error::{Error, Result};
use crate::{SECTOR_BYTES, SectorRead};

/// Metadata-partition block → absolute sector, through the Metadata File's extents
/// `(abs_start, sectors)` in file order.
#[derive(Debug, Clone)]
pub(crate) struct MetaMap {
    pub(super) extents: Vec<(u32, u32)>,
    // Whether the last extent runs on past its stated end.
    pub(super) open: bool,
}

impl MetaMap {
    /// One open-ended extent: the metadata partition is contiguous from `start`.
    pub(crate) fn contiguous(start: u32) -> Self {
        Self {
            extents: vec![(start, 0)],
            open: true,
        }
    }

    pub(super) fn start(&self) -> u32 {
        self.extents.first().map_or(0, |e| e.0)
    }

    // A write target must be backed by recorded sectors, including in the last extent.
    pub(super) fn to_abs_bounded(&self, mut rel: u32) -> Result<u32> {
        for &(start, sectors) in &self.extents {
            if rel < sectors {
                return start.checked_add(rel).ok_or(Error::unread(start));
            }
            rel -= sectors;
        }
        Err(Error::unread(self.start()))
    }

    pub(super) fn to_abs(&self, mut rel: u32) -> Result<u32> {
        let last = self.extents.len().saturating_sub(1);
        for (i, &(start, n)) in self.extents.iter().enumerate() {
            if rel < n || (i == last && self.open) {
                return start.checked_add(rel).ok_or(Error::unread(start));
            }
            rel -= n;
        }
        Err(Error::unread(self.start()))
    }
}

/// One allocation extent of a file, as its File Entry records it: `lba` counts from the start of a
/// partition. The rest is as in [`AbsExtent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IcbExtent {
    pub(super) lba: u32,
    pub(super) len: u32,
    pub(super) recorded: bool,
}

impl IcbExtent {
    pub(super) fn at(&self, lba: u32) -> AbsExtent {
        AbsExtent {
            lba,
            len: self.len,
            recorded: self.recorded,
        }
    }
}

/// An extent of a file, by its place on the disc. An unrecorded one stands for `len` zeros and
/// is not to be read; without it the data behind it would move up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbsExtent {
    /// The first sector, counted from the start of the disc.
    pub lba: u32,
    /// Its length in bytes, as recorded.
    pub len: u32,
    /// `false` where nothing was written (ECMA-167 4/14.14.1.1, types 1 and 2).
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
    pub(super) fn read(reader: &mut dyn SectorRead, abs: u32) -> Result<Self> {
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

    // ICB Tag file type (ECMA-167 4/14.6.6): 12 is a symbolic link.
    pub(super) fn is_link(&self) -> bool {
        self.icb[27] == 12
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

    // The file's or folder's bytes when the entry itself holds them.
    pub(super) fn embedded(&self) -> Result<Option<&[u8]>> {
        match self.is_entry() && self.embeds() {
            true => self.field().map(Some),
            false => Ok(None),
        }
    }

    // The list of extents the field starts. `seen` must come in empty: it is the loop guard, and
    // gets every continuation block read.
    pub(super) fn chain<'a>(&self, seen: &'a mut Vec<u32>) -> AdChain<'a> {
        let (at, left) = self.ads();
        let size = match self.icb[34] & 0x07 {
            1 => 16, // Long AD
            2 => 20, // Extended AD
            // Short AD. Anything else is reserved by 4/14.6.8; read it
            // with the 8-byte stride rather than fail the whole title.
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

    // Every extent of the file or folder, in file order, unrecorded ones too. The continuation
    // blocks read go in `seen`, which must come in empty: it is the loop guard.
    pub(super) fn extents(
        &self,
        reader: &mut dyn SectorRead,
        meta: &MetaMap,
        seen: &mut Vec<u32>,
    ) -> Result<Vec<IcbExtent>> {
        let field = self.field()?;
        // Embedded data is file content: read as descriptors it would give extents that are not
        // the file's. An empty file may be recorded so too, and has none.
        if self.embeds() {
            return match field {
                [] => Ok(Vec::new()),
                _ => Err(Error::EmbeddedData),
            };
        }
        let mut chain = self.chain(seen);
        let mut extents = Vec::new();
        while let Some(extent) = chain.next_extent(reader, |rel| meta.to_abs(rel))? {
            extents.push(extent);
        }
        Ok(extents)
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
        reader: &mut dyn SectorRead,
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
                return Err(Error::TooManyDescriptors);
            }
        }
    }
}

impl UdfFs {
    // [`FileEntry::extents`] of the file or folder at `meta_lba`.
    pub(super) fn read_icb_extents(
        &self,
        reader: &mut dyn SectorRead,
        meta_lba: u32,
        seen: &mut Vec<u32>,
    ) -> Result<Vec<IcbExtent>> {
        let entry = FileEntry::read(reader, self.meta_to_abs(meta_lba)?)?;
        entry.extents(reader, &self.meta, seen)
    }

    // Where an extent of a file is: file data counts from the start of the physical partition, not
    // of the metadata partition, where File Entries and folders are.
    pub(super) fn in_partition(&self, x: &IcbExtent) -> Result<AbsExtent> {
        let lba = self.partition_start.checked_add(x.lba);
        Ok(x.at(lba.ok_or(Error::unread(self.partition_start))?))
    }

    /// If the ICB at `meta_lba` stores its data inline (embedded, AD type 3),
    /// return the embedded bytes; `Ok(None)` for the normal extent-backed case.
    /// The caller trims to the entry's declared `size`.
    #[doc(hidden)]
    pub fn inline_data_at<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        let entry = FileEntry::read(&mut reader, self.meta_to_abs(meta_lba)?)?;
        Ok(entry.embedded()?.map(<[u8]>::to_vec))
    }

    /// The size the File Entry at `meta_lba` states. `Err` for a bad tag, which the listing
    /// shows as size 0.
    #[doc(hidden)]
    pub fn file_size_at<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        meta_lba: u32,
    ) -> Result<u64> {
        let entry = FileEntry::read(&mut reader, self.meta_to_abs(meta_lba)?)?;
        match entry.is_entry() {
            true => Ok(entry.info_length()),
            false => Err(Error::unread(entry.abs)),
        }
    }

    /// The extents of the file whose File Entry is at `meta_lba`, unrecorded ones flagged.
    #[doc(hidden)]
    pub fn extents_abs_at<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        meta_lba: u32,
    ) -> Result<Vec<AbsExtent>> {
        self.extents_abs_noting(reader, meta_lba, &mut Vec::new())
    }

    /// [`Self::extents_abs_at`], also listing the continuation blocks it read in `aeds` (empty
    /// on entry).
    #[doc(hidden)]
    pub fn extents_abs_noting<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        meta_lba: u32,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<AbsExtent>> {
        let extents = self.read_icb_extents(&mut reader, meta_lba, aeds)?;
        extents.iter().map(|x| self.in_partition(x)).collect()
    }
}

// Load the continuation block a type-3 AD points at: an Allocation Extent Descriptor
// (ECMA-167 4/14.5, tag 258, L_AD @20, ADs from 24). Returns (ad_start, ad_bytes).
// A revisited, non-AED or overrunning block is an unfollowable chain (`TooManyDescriptors`).
fn read_aed(
    reader: &mut dyn SectorRead,
    abs: u32,
    block: &mut [u8; SECTOR_BYTES],
    seen: &mut Vec<u32>,
) -> Result<(usize, usize)> {
    if seen.contains(&abs) {
        return Err(Error::TooManyDescriptors);
    }
    seen.push(abs);
    read_sector(reader, abs, block)?;
    let l_ad = le32(block, 20) as usize;
    if le16(block, 0) != 258 || l_ad > block.len() - 24 {
        return Err(Error::TooManyDescriptors);
    }
    Ok((24, l_ad))
}
