//! Allocation extents: the metadata block map, and reading the extent list a File Entry
//! records, continuation blocks included.

use super::directory::{MAX_AD_BLOCKS, info_length};
use super::{UdfFs, read_sector};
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
                return start.checked_add(rel).ok_or(Error::DiscRead {
                    sector: start as u64,
                    status: None,
                    sense: None,
                });
            }
            rel -= sectors;
        }
        Err(Error::DiscRead {
            sector: self.start() as u64,
            status: None,
            sense: None,
        })
    }

    pub(super) fn to_abs(&self, rel: u32) -> Result<u32> {
        let mut rel = rel;
        let last = self.0.len().saturating_sub(1);
        for (i, &(start, n)) in self.0.iter().enumerate() {
            if rel < n || i == last {
                return start.checked_add(rel).ok_or(Error::DiscRead {
                    sector: start as u64,
                    status: None,
                    sense: None,
                });
            }
            rel -= n;
        }
        Err(Error::DiscRead {
            sector: 0,
            status: None,
            sense: None,
        })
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
            .ok_or(Error::DiscRead {
                // Diagnostic sector only; meta_to_abs can overflow on a crafted
                // meta_lba, in which case 0 is a harmless placeholder for the
                // error-context field.
                sector: self.meta_to_abs(meta_lba).unwrap_or(0) as u64,
                status: None,
                sense: None,
            })
    }

    // If this ICB embeds its data inline (ICB Tag flags low 3 bits == 3), return those bytes;
    // `Ok(None)` for the normal extent-backed case.
    pub(super) fn read_inline_data(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        let icb_abs = self.meta_to_abs(meta_lba)?;
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, icb_abs, &mut icb)?;
        let tag = u16::from_le_bytes([icb[0], icb[1]]);
        if !matches!(tag, 261 | 266) {
            return Ok(None);
        }
        // ICB Tag flags: u16 at absolute offset 34, low 3 bits select the AD
        // type. 3 == data embedded inline in the ICB.
        let icb_flags = u16::from_le_bytes([icb[34], icb[35]]);
        if (icb_flags & 0x07) != 3 {
            return Ok(None);
        }
        // For an embedded file the allocation-descriptor field holds the data itself.
        let (at, len) = ad_field(&icb, tag).ok_or(Error::DiscRead {
            sector: icb_abs as u64,
            status: None,
            sense: None,
        })?;
        Ok(Some(icb[at..at + len].to_vec()))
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
        let icb_abs = self.meta_to_abs(meta_lba)?;
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, icb_abs, &mut icb)?;

        let tag = u16::from_le_bytes([icb[0], icb[1]]);

        // Extended File Entry (UDF 2.50, used by BD-ROM) or standard File Entry.
        let bad_entry = || Error::DiscRead {
            sector: icb_abs as u64,
            status: None,
            sense: None,
        };
        if !matches!(tag, 261 | 266) {
            return Err(bad_entry());
        }
        let (ad_offset, l_ad) = ad_field(&icb, tag).ok_or_else(bad_entry)?;

        // AD type lives in ICB Tag flags (low 3 bits) at offset 34: 0=Short(8B),
        // 1=Long(16B), 2=Extended(20B), 3=embedded. Must be honoured — a hardcoded
        // 8-byte stride on Long-AD files reads impl_use garbage, truncating BD-ROM titles.
        let icb_flags = u16::from_le_bytes([icb[34], icb[35]]);
        let ad_type = (icb_flags & 0x07) as usize;
        // Type 3 is EMBEDDED data (field holds file content, not ADs); misreading it as
        // (length, LBA) pairs manufactures bogus extents a rip emits as stream data at
        // rc=0, so this must ERROR. Only tiny files use it (2 KiB cap, e.g. AACS keys).
        if ad_type == 3 {
            // ...except a zero-length file, legally encodable as embedded-with-nothing:
            // no extents and no content, so return the empty list rather than error,
            // matching what a zero-length file already produces today.
            if l_ad == 0 {
                return Ok(Vec::new());
            }
            return Err(Error::UdfEmbeddedData);
        }
        let ad_size: usize = match ad_type {
            0 => 8,  // Short AD
            1 => 16, // Long AD
            2 => 20, // Extended AD
            // Anything else is reserved by 4/14.6.8; fall back to the
            // historical 8-byte stride rather than fail the whole title.
            _ => 8,
        };

        let mut extents = Vec::new();

        // Parse the first allocation-descriptor list from the ICB. A type-3 descriptor
        // ("next extent of allocation descriptors") points at a continuation block in
        // the metadata partition; follow the chain, bounding hops to avoid looping.
        let mut block = icb;
        let mut ad_start = ad_offset;
        let mut ad_bytes = l_ad;
        // Set only when a block ends the chain (no continuation pointer). Running out
        // of hops instead leaves `extents` describing only PART of the file, which is
        // worse than failing — see the error's own documentation.
        let mut chain_ended = false;

        for _ in 0..MAX_AD_BLOCKS {
            let num_descriptors = ad_bytes / ad_size;
            let mut next_block: Option<u32> = None;

            for i in 0..num_descriptors {
                let off = ad_start + i * ad_size;
                if off + ad_size > block.len() {
                    break;
                }

                let raw_len = u32::from_le_bytes([
                    block[off],
                    block[off + 1],
                    block[off + 2],
                    block[off + 3],
                ]);
                let extent_type = raw_len >> 30;
                let data_len = raw_len & 0x3FFF_FFFF;
                // Short and Long ADs carry the extent LBA at off+4. Extended
                // ADs (20 bytes) place their extent_location lb_addr after
                // three length fields, at off+12.
                let lba_off = if ad_size == 20 { off + 12 } else { off + 4 };
                let data_lba = u32::from_le_bytes([
                    block[lba_off],
                    block[lba_off + 1],
                    block[lba_off + 2],
                    block[lba_off + 3],
                ]);

                // Any AD whose 30-bit length is 0 ends the list (ECMA-167 4/12), whatever
                // its type; continuation blocks' trailing zero padding stops here too.
                if data_len == 0 {
                    break;
                }
                match extent_type {
                    0 => extents.push(IcbExtent {
                        lba: data_lba,
                        len: data_len,
                        recorded: true,
                    }),
                    // Types 1/2 (ECMA-167 4/14.14.1.1) are sparse holes: no on-disc data,
                    // but the extent occupies `data_len` bytes of file space, so it must
                    // be KEPT with `recorded: false` — dropping it silently truncates/corrupts.
                    1 | 2 => extents.push(IcbExtent {
                        lba: data_lba,
                        len: data_len,
                        recorded: false,
                    }),
                    3 => {
                        // Continuation: the rest of the ADs live in the block
                        // at data_lba (metadata-partition-relative). Stop
                        // scanning this block and follow the pointer.
                        next_block = Some(data_lba);
                        break;
                    }
                    // Unreachable: `extent_type` is 2-bit `raw_len >> 30`, 0-3 all
                    // handled above; kept as a conservative stop, not a panic. New
                    // types must be handled here, else this silently truncates (as type 2 once was).
                    _ => break,
                }
            }

            match next_block {
                Some(cont_lba) => {
                    let abs = self.meta_to_abs(cont_lba)?;
                    (ad_start, ad_bytes) = read_aed(reader, abs, &mut block, seen_aeds)?;
                }
                None => {
                    chain_ended = true;
                    break;
                }
            }
        }

        if !chain_ended {
            return Err(Error::UdfAdChainTooLong);
        }

        Ok(extents)
    }

    /// If the ICB at `meta_lba` stores its data inline (embedded, AD type 3),
    /// return the embedded bytes; `Ok(None)` for the normal extent-backed case.
    /// Public wrapper over `read_inline_data` so the
    /// per-file tree extractor can honor inline nav files without re-walking a
    /// path. The caller trims to the entry's declared `size`.
    pub fn inline_data_at(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.read_inline_data(reader, meta_lba)
    }

    // The size the File Entry at `meta_lba` states. `Err` for a bad tag, which the listing
    // shows as size 0.
    pub(crate) fn file_size_at(&self, reader: &mut dyn SectorSource, meta_lba: u32) -> Result<u64> {
        let abs = self.meta_to_abs(meta_lba)?;
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, abs, &mut icb)?;
        match u16::from_le_bytes([icb[0], icb[1]]) {
            261 | 266 => Ok(info_length(&icb)),
            _ => Err(Error::DiscRead {
                sector: u64::from(abs),
                status: None,
                sense: None,
            }),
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
                .ok_or(Error::DiscRead {
                    sector: self.partition_start as u64,
                    status: None,
                    sense: None,
                })?;
            out.push(AbsExtent {
                lba: abs,
                len: ext.len,
                recorded: ext.recorded,
            });
        }
        Ok(out)
    }
}

// Where the allocation-descriptor field of a File Entry (261) or Extended File Entry (266)
// starts, and its length (ECMA-167 4/14.9, 4/14.17). `None` when it overruns the sector.
pub(super) fn ad_field(icb: &[u8; SECTOR_BYTES], tag: u16) -> Option<(usize, usize)> {
    let at = if tag == 266 { 208 } else { 168 };
    let word = |o: usize| u32::from_le_bytes([icb[o], icb[o + 1], icb[o + 2], icb[o + 3]]) as usize;
    let start = (at + 8usize).checked_add(word(at))?;
    let len = word(at + 4);
    (start.checked_add(len)? <= icb.len()).then_some((start, len))
}

// Load the continuation block a type-3 AD points at: an Allocation Extent Descriptor
// (ECMA-167 4/14.5, tag 258, L_AD @20, ADs from 24). Returns (ad_start, ad_bytes).
// A revisited, non-AED or overrunning block is an unfollowable chain (UdfAdChainTooLong).
pub(super) fn read_aed(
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
    let l_ad = u32::from_le_bytes([block[20], block[21], block[22], block[23]]) as usize;
    if u16::from_le_bytes([block[0], block[1]]) != 258 || l_ad > block.len() - 24 {
        return Err(Error::UdfAdChainTooLong);
    }
    Ok((24, l_ad))
}
