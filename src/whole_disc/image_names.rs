//! The decrypted-name rename (root folder `AACS` → `SCAA`) for a finished ISO. Rescue passes
//! copy the disc's own names;
//! the caller renames once at the end from [`plan_image_names`], so sectors written by
//! different passes never mix renamed and original metadata.

use super::DECRYPTED_NAME_RULES;
use crate::consts::SECTOR_BYTES;
use crate::error::{Error, Result};
use crate::sector::{FileSectorSource, SectorSource};
use std::path::Path;

/// What a decrypted copy did with its root `AACS` folder. The AACS files themselves are
/// never changed.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecryptedNames {
    /// The copy's root lists `SCAA` and no `AACS`. `mirror_sectors_restored` counts
    /// metadata mirror sectors rebuilt from the main copy.
    Renamed { mirror_sectors_restored: u32 },
    /// The copy keeps its `AACS` folder; its content is still decrypted.
    Kept { cause: NamesKept },
}

/// Why a copy keeps its `AACS` folder.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamesKept {
    /// The root directory could not be read; a run that reads it can rename the folder.
    Damaged,
    /// The disc (or, for a folder, the host) already has an `SCAA`.
    Collision,
    /// Metadata the rename does not handle, or a write that did not take.
    Unexpected,
}

impl NamesKept {
    /// The cause behind a [`plan_image_names`] error over `unreadable` `(start, count)` ranges.
    pub fn from_plan_error(e: &Error, unreadable: &[(u32, u32)]) -> Self {
        match e {
            Error::DirNameCollision { .. } => Self::Collision,
            Error::DiscRead { sector, .. } if masked(unreadable, *sector) => Self::Damaged,
            _ => Self::Unexpected,
        }
    }
}

/// The final bytes of every sector an ISO rename touches.
#[derive(Debug)]
pub struct ImageNames {
    /// `(lba, bytes)`, ascending: whole sectors to write.
    pub sectors: Vec<(u32, Box<[u8; SECTOR_BYTES]>)>,
    /// Metadata mirror sectors among `sectors` rebuilt from the main copy.
    pub restored: Vec<u32>,
}

/// A source that fails every sector in its `(start, count)` ranges, so an unrecovered
/// sector in an image reads as unreadable instead of as zeros.
pub struct Masked<S> {
    inner: S,
    unreadable: Vec<(u32, u32)>,
}

impl<S: SectorSource> Masked<S> {
    pub fn new(inner: S, unreadable: &[(u32, u32)]) -> Self {
        Self {
            inner,
            unreadable: super::merge_ranges(unreadable.to_vec()),
        }
    }
}

impl<S: SectorSource> Masked<S> {
    // Fails a read that touches a masked sector.
    fn refuse(&self, lba: u32, count: u16) -> Result<()> {
        let end = lba as u64 + count as u64;
        if let Some(&(s, _)) = self
            .unreadable
            .iter()
            .find(|&&(s, n)| (s as u64) < end && s as u64 + n as u64 > lba as u64)
        {
            return Err(Error::DiscRead {
                sector: s.max(lba) as u64,
                status: None,
                sense: None,
            });
        }
        Ok(())
    }
}

fn masked(unreadable: &[(u32, u32)], lba: u64) -> bool {
    unreadable
        .iter()
        .any(|&(s, n)| lba >= s as u64 && lba < s as u64 + n as u64)
}

impl<S: SectorSource> SectorSource for Masked<S> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        self.refuse(lba, count)?;
        self.inner.read_sectors(lba, count, buf, recovery)
    }

    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        self.refuse(lba, count)?;
        self.inner.read_sectors_fua(lba, count, buf, recovery, fua)
    }

    fn set_speed(&mut self, kbs: u16) {
        self.inner.set_speed(kbs);
    }

    fn set_unit_base(&mut self, lba: u32) {
        self.inner.set_unit_base(lba);
    }

    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }

    fn random_access(&self) -> bool {
        self.inner.random_access()
    }
}

/// Plan the decrypted-name rename (root `AACS` → `SCAA`) of the ISO at `path`, reading
/// `unreadable` `(start, count)` ranges as errors. `None` when the main copy has nothing to
/// rename: no `AACS` folder, or already renamed. That includes a rename cut short before the
/// mirror was written: no plan repairs it, and [`check_image_names`] reports it as
/// `Kept { Unexpected }`. Never writes.
pub fn plan_image_names(path: &Path, unreadable: &[(u32, u32)]) -> Result<Option<ImageNames>> {
    let mut src = Masked::new(FileSectorSource::open(path)?, unreadable);
    let plan = match crate::udf::read_name_patches(&mut src, DECRYPTED_NAME_RULES)? {
        Some(plan) if !plan.is_empty() => plan,
        _ => return Ok(None),
    };
    let restored = plan.fills.iter().map(|(lba, _)| *lba).collect();
    let mut sectors = plan.fills;
    for patch in &plan.patches {
        let i = match sectors.iter().position(|(lba, _)| *lba == patch.lba) {
            Some(i) => i,
            None => {
                let mut bytes = Box::new([0u8; SECTOR_BYTES]);
                if src.read_sectors(patch.lba, 1, &mut bytes[..], true)? != SECTOR_BYTES {
                    return Err(Error::DiscRead {
                        sector: patch.lba as u64,
                        status: None,
                        sense: None,
                    });
                }
                sectors.push((patch.lba, bytes));
                sectors.len() - 1
            }
        };
        sectors[i].1[patch.offset] = patch.value;
    }
    sectors.sort_by_key(|(lba, _)| *lba);
    Ok(Some(ImageNames { sectors, restored }))
}

// `check_image_names` judges one rule.
const _: () = assert!(DECRYPTED_NAME_RULES.len() == 1);

/// Whether the ISO at `path` has renamed its root `AACS` folder: `SCAA` and no `AACS` is
/// `Renamed`, a listed `AACS` is `Kept`, neither is `None` (no AACS folder). An unmountable
/// image, or a root list cut short before either name, is `Kept { Damaged }` only if `aacs`.
/// `Renamed` goes by the main copy. A readable mirror directory sector must agree with it; an
/// unreadable or blank one has no say, but an unreadable mirror File Entry is
/// `Kept { Damaged }`. Reports `mirror_sectors_restored: 0`; the writer knows its own count.
pub fn check_image_names(
    path: &Path,
    unreadable: &[(u32, u32)],
    aacs: bool,
) -> Option<DecryptedNames> {
    let kept = |cause| Some(DecryptedNames::Kept { cause });
    let Ok(file) = FileSectorSource::open(path) else {
        return if aacs {
            kept(NamesKept::Unexpected)
        } else {
            None
        };
    };
    let mut src = Masked::new(file, unreadable);
    let Ok(fs) = crate::udf::read_filesystem_inner(&mut src, false) else {
        return if aacs { kept(NamesKept::Damaged) } else { None };
    };
    let rule = DECRYPTED_NAME_RULES[0];
    let entries = &fs.find_dir(rule.dir)?.entries;
    let listed = |name: &str| entries.iter().any(|e| e.name.eq_ignore_ascii_case(name));
    match (listed(rule.from), listed(rule.to)) {
        // Re-plan to learn why the original name stayed.
        (true, _) => match fs.name_plan(&mut src, DECRYPTED_NAME_RULES) {
            Err(e) => kept(NamesKept::from_plan_error(&e, unreadable)),
            Ok(_) => kept(NamesKept::Unexpected),
        },
        // Renamed on main: the reverse plan reads the mirror, and refuses two readable
        // copies that differ (a mirror still listing `AACS`).
        (false, true) => {
            let back = crate::udf::NameRule {
                dir: rule.dir,
                from: rule.to,
                to: rule.from,
            };
            match fs.name_plan(&mut src, &[back]) {
                Ok(_) => Some(DecryptedNames::Renamed {
                    mirror_sectors_restored: 0,
                }),
                Err(e) => kept(NamesKept::from_plan_error(&e, unreadable)),
            }
        }
        // The list is cut short: the folder may be behind the damage.
        (false, false) if aacs && fs.cut_short(&fs.root).is_some() => kept(NamesKept::Damaged),
        (false, false) => None,
    }
}

#[cfg(test)]
#[path = "image_names_tests.rs"]
mod tests;
