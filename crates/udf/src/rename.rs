//! Same-length renames of files and folders in an image, as byte patches.

use super::directory::{Fid, fid_list_len};
use super::extents::FileEntry;
use super::{DirEntry, SECTOR_BYTES, SectorRead, UdfFs, parse_udf_name, read_sector};
use crate::Fault;
use crate::bytes::le16;
use crate::error::{Error, Result};
use crate::image::MAX_DIR_BYTES;
use crate::mount::decode_metadata_file_extents;

/// Gives the file or folder `from` in the folder `dir` the name `to`, which must be as long.
#[derive(Clone, Copy)]
pub struct NameRule {
    /// The path of the folder; `/` is the root.
    pub dir: &'static str,
    /// The present name, in any case.
    pub from: &'static str,
    /// The new name.
    pub to: &'static str,
}

/// One byte to write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SectorBytePatch {
    /// The sector.
    pub lba: u32,
    /// Where in the sector.
    pub offset: usize,
    /// The byte.
    pub value: u8,
}

/// What a rename writes: first `fills`, then `patches`.
#[derive(Debug, Default)]
pub struct NamePlan {
    /// The bytes that change, in the order of the disc.
    pub patches: Vec<SectorBytePatch>,
    /// Sectors of the metadata mirror that are lost, and the bytes of the main copy for them.
    pub fills: Vec<(u32, Box<[u8; SECTOR_BYTES]>)>,
}

impl NamePlan {
    /// Whether there is nothing to write.
    pub fn is_empty(&self) -> bool {
        self.patches.is_empty() && self.fills.is_empty()
    }
}

#[derive(Clone, Copy)]
struct Span {
    logical: usize,
    len: usize,
    lba: u32,
    offset: usize,
    meta_lba: u32,
}

#[derive(Clone, Copy)]
struct MetadataBytePatch {
    meta_lba: u32,
    patch: SectorBytePatch,
}

struct InlineOwner {
    meta_lba: u32,
    sector: [u8; SECTOR_BYTES],
    descriptor_end: usize,
}

// The directory's whole bytes, where they lie, its File Entry sector, that entry when it embeds
// them, and how many of the bytes are the list.
type DirectoryBytes = (Vec<u8>, Vec<Span>, u32, Option<InlineOwner>, usize);

fn encoded_like(old: &[u8], replacement: &str, lba: u32) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(old.len());
    match old.first().copied() {
        Some(8) if replacement.is_ascii() => {
            out.push(8);
            out.extend_from_slice(replacement.as_bytes());
        }
        Some(16) => {
            out.push(16);
            for unit in replacement.encode_utf16() {
                out.extend_from_slice(&unit.to_be_bytes());
            }
        }
        _ => return Err(Error::unread(lba)),
    }
    if out.len() != old.len() {
        return Err(Error::unread(lba));
    }
    Ok(out)
}

/// The checksum of a descriptor tag (ECMA-167 3/7.2.3): of its first 16 bytes, which `tag` must
/// have.
pub fn tag_checksum(tag: &[u8]) -> u8 {
    tag[..16]
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != 4)
        .fold(0u8, |sum, (_, byte)| sum.wrapping_add(*byte))
}

/// The CRC of a descriptor (ECMA-167 3/7.2.6): CRC-16 with polynomial 0x1021 and no seed.
pub fn descriptor_crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

// A descriptor's existing tag checksum, and its CRC when it declares one (`crc_len` bytes from
// 16). Rewriting the checksums of a corrupt descriptor would vouch for garbage.
pub(super) fn tag_intact(bytes: &[u8], crc_len: usize) -> bool {
    bytes.len() >= 16
        && bytes[4] == tag_checksum(bytes)
        && (crc_len == 0
            || (bytes.len() >= 16 + crc_len
                && le16(bytes, 8) == descriptor_crc16(&bytes[16..16 + crc_len])))
}

// Gives a changed descriptor its CRC and then its tag checksum.
fn retag(bytes: &mut [u8], crc_len: usize) {
    let crc = descriptor_crc16(&bytes[16..16 + crc_len]);
    bytes[8..10].copy_from_slice(&crc.to_le_bytes());
    bytes[4] = tag_checksum(bytes);
}

fn location(spans: &[Span], byte: usize, lba: u32) -> Result<(u32, usize, u32)> {
    let span = spans
        .iter()
        .find(|span| byte >= span.logical && byte < span.logical + span.len)
        .ok_or_else(|| Error::unread(lba))?;
    Ok((span.lba, span.offset + byte - span.logical, span.meta_lba))
}

/// What to write where, so that every entry that one of `rules` names has its new name. `None` when
/// there is no UDF file system by the anchor at sector 256: backups of it are not tried. Names, and
/// the checksums over them, are all that changes.
pub fn read_name_patches<R: SectorRead + ?Sized>(
    reader: &mut R,
    rules: &[NameRule],
) -> Result<Option<NamePlan>> {
    let fs = match crate::read_filesystem_inner(reader) {
        Ok(fs) => fs,
        Err(Error::NotUdf) => return Ok(None),
        Err(e) => return Err(e),
    };
    fs.name_plan(reader, rules).map(Some)
}

impl UdfFs {
    /// [`read_name_patches`] of a file system already mounted.
    #[doc(hidden)]
    pub fn name_plan<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        rules: &[NameRule],
    ) -> Result<NamePlan> {
        self.plan_names(&mut reader, rules)
    }

    fn plan_names(&self, reader: &mut dyn SectorRead, rules: &[NameRule]) -> Result<NamePlan> {
        let mut all = Vec::new();
        let mut inline_owners: Vec<InlineOwner> = Vec::new();
        for &rule in rules {
            let Some(dir) = self.find_dir(rule.dir) else {
                continue;
            };
            let count = dir
                .entries
                .iter()
                .filter(|e| e.name.eq_ignore_ascii_case(rule.from))
                .count();
            if count == 0 {
                if self.cut_short(dir).is_some() {
                    tracing::warn!(target: "udf", dir = rule.dir, name = rule.from, "the folder's list is cut short; a file of this name may keep it");
                }
                continue;
            }
            // A name that changes its case alone is not in its own way.
            let taken = |e: &DirEntry| {
                e.name.eq_ignore_ascii_case(rule.to) && !e.name.eq_ignore_ascii_case(rule.from)
            };
            if count != 1 || dir.entries.iter().any(taken) {
                return Err(Error::NameCollision {
                    path: format!("{}/{}", rule.dir.trim_end_matches('/'), rule.to),
                });
            }
            let (data, spans, icb_lba, inline_owner, list) =
                self.directory_bytes(reader, dir.meta_lba)?;
            let first_patch = all.len();
            let mut pos = 0;
            let mut found = 0;
            // The mount's own rule for where the list ends.
            while pos < list && pos + Fid::HEADER <= data.len() {
                let fid = Fid::at(&data, pos);
                if fid.tag == 0 {
                    break;
                }
                if fid.tag != Fid::TAG || fid.name.end > data.len() {
                    return Err(Error::unread(icb_lba));
                }
                let old = &data[fid.name.clone()];
                // A directory (0x02) renames like a file, since only its FID's name bytes change.
                if !fid.passed_over() && parse_udf_name(old).eq_ignore_ascii_case(rule.from) {
                    found += 1;
                    let crc_len = usize::from(le16(&data, pos + 10));
                    // CRC length 0: no CRC to recompute; only the name bytes change.
                    let covered = match crc_len {
                        0 => fid.name.end,
                        n => pos + 16 + n,
                    };
                    if !(fid.name.end..=fid.next).contains(&covered) || covered > data.len() {
                        return Err(Error::unread(icb_lba));
                    }
                    let mut new = data[pos..covered].to_vec();
                    if !tag_intact(&new, crc_len) {
                        return Err(Error::unread(icb_lba));
                    }
                    new[fid.name.start - pos..fid.name.end - pos]
                        .copy_from_slice(&encoded_like(old, rule.to, icb_lba)?);
                    if crc_len != 0 {
                        retag(&mut new, crc_len);
                    }
                    for (i, (&before, &value)) in data[pos..covered].iter().zip(&new).enumerate() {
                        if before != value {
                            let (lba, offset, meta_lba) = location(&spans, pos + i, icb_lba)?;
                            all.push(MetadataBytePatch {
                                meta_lba,
                                patch: SectorBytePatch { lba, offset, value },
                            });
                        }
                    }
                }
                pos = fid.next;
            }
            if found != 1 {
                return Err(Error::unread(icb_lba));
            }
            if all.len() > first_patch
                && let Some(owner) = inline_owner
                && !inline_owners.iter().any(|o| o.meta_lba == owner.meta_lba)
            {
                inline_owners.push(owner);
            }
        }
        // Embedded FIDs are part of their FE/EFE descriptor body. Finalize its
        // tag only after every rule, so its CRC includes all child edits.
        for owner in inline_owners {
            let icb_lba = self.meta_to_abs(owner.meta_lba)?;
            let crc_len = usize::from(le16(&owner.sector, 10));
            // `tag_intact` refuses a CRC past the sector.
            if 16 + crc_len > owner.descriptor_end || !tag_intact(&owner.sector, crc_len) {
                return Err(Error::unread(icb_lba));
            }
            // ECMA-167 permits an omitted CRC. Preserve that policy, as well as
            // shorter declared coverage, rather than repairing/expanding it.
            if crc_len == 0 {
                continue;
            }
            let mut final_sector = owner.sector;
            for patch in all.iter().filter(|patch| patch.meta_lba == owner.meta_lba) {
                final_sector[patch.patch.offset] = patch.patch.value;
            }
            retag(&mut final_sector, crc_len);
            for offset in [4, 8, 9] {
                if owner.sector[offset] != final_sector[offset] {
                    all.push(MetadataBytePatch {
                        meta_lba: owner.meta_lba,
                        patch: SectorBytePatch {
                            lba: icb_lba,
                            offset,
                            value: final_sector[offset],
                        },
                    });
                }
            }
        }
        self.project_metadata_patches(reader, all)
    }

    fn project_metadata_patches(
        &self,
        reader: &mut dyn SectorRead,
        patches: Vec<MetadataBytePatch>,
    ) -> Result<NamePlan> {
        let mut all: Vec<_> = patches.iter().map(|p| p.patch).collect();
        let mut fills = Vec::new();
        if !patches.is_empty()
            && let Some(mirror) = self.meta_mirror.filter(|mirror| mirror.duplicated)
        {
            let fe_lba = self
                .partition_start
                .checked_add(mirror.location)
                .ok_or_else(|| Error::unread(self.partition_start))?;
            let mut fe = [0u8; SECTOR_BYTES];
            read_sector(reader, fe_lba, &mut fe)?;
            let map = decode_metadata_file_extents(&fe, self.partition_start, fe_lba, true)?.map;
            let mut ordered = patches;
            ordered.sort_by_key(|p| p.meta_lba);
            let mut previous = None;
            let mut mirror_lba = 0;
            for p in ordered {
                if previous != Some(p.meta_lba) {
                    mirror_lba = map.to_abs_bounded(p.meta_lba)?;
                    let main_lba = self.meta_to_abs(p.meta_lba)?;
                    let mut main = [0u8; SECTOR_BYTES];
                    let mut copy = [0u8; SECTOR_BYTES];
                    read_sector(reader, main_lba, &mut main)?;
                    // An unreadable, short or blanked mirror sector is rebuilt from main; what is
                    // not the sector's fault and two readable copies that disagree are not.
                    let lost = match read_sector(reader, mirror_lba, &mut copy) {
                        Err(e) => match e.fault(reader) {
                            Some(Fault::Sector | Fault::NoAnswer | Fault::Locked) => true,
                            _ => return Err(e),
                        },
                        Ok(()) => copy.iter().all(|&b| b == 0) && main.iter().any(|&b| b != 0),
                    };
                    if lost {
                        fills.push((mirror_lba, Box::new(main)));
                    } else if main != copy {
                        return Err(Error::unread(mirror_lba));
                    }
                    previous = Some(p.meta_lba);
                }
                all.push(SectorBytePatch {
                    lba: mirror_lba,
                    ..p.patch
                });
            }
        }
        all.sort_by_key(|p| (p.lba, p.offset));
        for pair in all.windows(2) {
            if pair[0].lba == pair[1].lba
                && pair[0].offset == pair[1].offset
                && pair[0].value != pair[1].value
            {
                return Err(Error::unread(pair[0].lba));
            }
        }
        all.dedup();
        Ok(NamePlan {
            patches: all,
            fills,
        })
    }

    fn directory_bytes(
        &self,
        reader: &mut dyn SectorRead,
        meta_lba: u32,
    ) -> Result<DirectoryBytes> {
        let entry = FileEntry::read(reader, self.meta_to_abs(meta_lba)?)?;
        let icb_lba = entry.abs;
        let field = entry.field()?;
        if entry.embeds() {
            let (ad_at, ad_len) = entry.ads();
            return Ok((
                field.to_vec(),
                vec![Span {
                    logical: 0,
                    len: ad_len,
                    lba: icb_lba,
                    offset: ad_at,
                    meta_lba,
                }],
                icb_lba,
                Some(InlineOwner {
                    meta_lba,
                    sector: entry.icb,
                    descriptor_end: ad_at + ad_len,
                }),
                fid_list_len(&entry, ad_len),
            ));
        }

        let mut data = Vec::new();
        let mut spans = Vec::new();
        for extent in entry.extents(reader, &self.meta, &mut Vec::new())? {
            if !extent.recorded {
                return Err(Error::unread(icb_lba));
            }
            let mut left = extent.len as usize;
            for index in 0..left.div_ceil(SECTOR_BYTES) {
                let rel = extent
                    .lba
                    .checked_add(index as u32)
                    .ok_or_else(|| Error::unread(icb_lba))?;
                let lba = self.meta_to_abs(rel)?;
                let mut sector = [0u8; SECTOR_BYTES];
                read_sector(reader, lba, &mut sector)?;
                let len = left.min(SECTOR_BYTES);
                spans.push(Span {
                    logical: data.len(),
                    len,
                    lba,
                    offset: 0,
                    meta_lba: rel,
                });
                data.extend_from_slice(&sector[..len]);
                left -= len;
                if data.len() > MAX_DIR_BYTES as usize {
                    return Err(Error::unread(icb_lba));
                }
            }
        }
        let list = fid_list_len(&entry, data.len());
        Ok((data, spans, icb_lba, None, list))
    }
}
