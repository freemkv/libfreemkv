//! The order in which the keys of a disc are tried: from what the key files have and what the
//! drive gives to Unit Keys, or to what is missing for them.

use std::borrow::Cow;

use crate::Error;
use crate::key_files::KeyFiles;
use crate::keydb_format::DiscEntry;
use crate::source::ResolveCtx;
use aacs::derive::{
    decrypt_unit_key, derive_media_key_from_dk, derive_media_key_from_pk, derive_vuk,
};
use aacs::types::{DeviceKey, Vid};

/// Keys that were kept when the disc was opened before.
// No `Debug` here and below: the fields are keys.
#[derive(Default, Clone, Copy)]
pub struct Kept {
    pub media_key: Option<[u8; 16]>,
    pub volume_key: Option<[u8; 16]>,
}

/// A key or an ID of the disc.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Found {
    pub key: [u8; 16],
    /// It is from the disc's entry in a key file, or made with something from there. Nothing has
    /// checked that.
    pub from_entry: bool,
}

/// Why there is no key, or not more of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    /// None of the key files is there.
    KeyFile,
    /// No key opens the disc's MKB, and the entry has no media key.
    MediaKey,
    /// The drive gives no Volume ID, and the entry has none.
    VolumeId,
}

/// Where the keys of a [`Candidate`] come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// The volume key that was kept.
    KeptVolumeKey,
    /// The media key and the Volume ID.
    MediaKey,
    /// The volume key of the entry.
    EntryVolumeKey,
    /// The unit keys or title keys of the entry.
    EntryKeys,
}

const DISC_FIRST: &[Origin] = &[
    Origin::KeptVolumeKey,
    Origin::MediaKey,
    Origin::EntryVolumeKey,
    Origin::EntryKeys,
];
const ENTRY_FIRST: &[Origin] = &[Origin::EntryKeys, Origin::EntryVolumeKey, Origin::MediaKey];

/// Keys that can be those of the disc. Only its content shows whether they are.
pub struct Candidate {
    pub from: Origin,
    /// Of a volume key: one for each encrypted key of the disc, in its order, numbered from 1. Of
    /// the entry: as they stand there.
    pub unit_keys: Vec<(u32, [u8; 16])>,
    /// The title keys of an HD DVD in the entry, as they stand there.
    pub title_keys: Vec<(u32, [u8; 16])>,
    pub volume_key: Option<Found>,
}

/// The keys of key files that are of use for one disc.
pub(crate) struct Keys<'a> {
    pub(crate) entry: Option<Cow<'a, DiscEntry>>,
    pub(crate) processing_keys: Cow<'a, [[u8; 16]]>,
    pub(crate) device_keys: Cow<'a, [DeviceKey]>,
}

/// The [`Candidate`]s for a disc, one after the other. Each step is made when it is asked for:
/// the key files are read when the first key of theirs is needed, [`ResolveCtx::vid`] is called
/// once at most and only with a media key in hand, and [`ResolveCtx::mkb`] only to open it.
///
/// This is no [`KeySource`](crate::source::KeySource): media keys and volume keys never come from
/// a key service, and never go to one.
pub struct Candidates<'a> {
    disc: &'a dyn ResolveCtx,
    // `None` once they are read.
    files: Option<&'a KeyFiles>,
    keys: Option<Keys<'a>>,
    steps: std::slice::Iter<'static, Origin>,
    entry_first: bool,
    kept_volume_key: Option<[u8; 16]>,
    media_key: Option<Found>,
    // The Volume ID of the disc itself, once it was asked for.
    own_id: Option<Option<Vid>>,
    missing: Option<Missing>,
}

impl<'a> Candidates<'a> {
    /// What the disc itself leads to goes before its entry, as in libaacs.
    pub(crate) fn disc_first(files: &'a KeyFiles, disc: &'a dyn ResolveCtx, kept: Kept) -> Self {
        Self {
            disc,
            files: Some(files),
            keys: None,
            steps: DISC_FIRST.iter(),
            entry_first: false,
            kept_volume_key: kept.volume_key,
            media_key: kept.media_key.map(|key| Found {
                key,
                from_entry: false,
            }),
            own_id: None,
            missing: None,
        }
    }

    /// The entry goes first. With a volume key or a media key in it the MKB is not opened.
    pub(crate) fn entry_first(keys: Keys<'a>, disc: &'a dyn ResolveCtx) -> Self {
        // Without encrypted keys a volume key opens nothing.
        let count = if disc.enc_title_keys().is_empty() {
            1
        } else {
            ENTRY_FIRST.len()
        };
        Self {
            disc,
            files: None,
            keys: Some(keys),
            steps: ENTRY_FIRST[..count].iter(),
            entry_first: true,
            kept_volume_key: None,
            media_key: None,
            own_id: None,
            missing: None,
        }
    }

    /// What kept the steps so far from a media key with its Volume ID.
    pub fn missing(&self) -> Option<Missing> {
        self.missing
    }

    /// The media key: the one that was kept, or from the MKB, or the entry's.
    pub fn media_key(&mut self) -> Result<Result<Found, Missing>, Error> {
        if let Some(found) = self.media_key {
            return Ok(Ok(found));
        }
        let (disc, entry_first) = (self.disc, self.entry_first);
        let Some(keys) = self.keys()? else {
            return Ok(Err(Missing::KeyFile));
        };
        let given = keys.entry.as_ref().and_then(|entry| entry.media_key);
        // The MKB itself tells a right key from a wrong one.
        let with_pk = || derive_media_key_from_pk(disc.mkb(), &keys.processing_keys);
        let with_dk = || derive_media_key_from_dk(disc.mkb(), &keys.device_keys);
        let checked = match (entry_first, given) {
            (true, Some(_)) => None,
            (true, None) => with_pk().or_else(with_dk),
            (false, _) => with_dk().or_else(with_pk),
        };
        self.media_key = checked.or(given).map(|key| Found {
            key,
            from_entry: checked.is_none(),
        });
        Ok(self.media_key.ok_or(Missing::MediaKey))
    }

    /// The Volume ID: the disc's own, or else the entry's.
    pub fn volume_id(&mut self) -> Result<Result<Found, Missing>, Error> {
        let own = *self.own_id.get_or_insert_with(|| self.disc.vid());
        if let Some(Vid(key)) = own {
            return Ok(Ok(Found {
                key,
                from_entry: false,
            }));
        }
        let Some(keys) = self.keys()? else {
            return Ok(Err(Missing::KeyFile));
        };
        let given = keys.entry.as_ref().and_then(|entry| entry.vid);
        Ok(given.map(from_entry).ok_or(Missing::VolumeId))
    }

    fn keys(&mut self) -> Result<Option<&Keys<'a>>, Error> {
        if let Some(files) = self.files {
            self.keys = files.read(self.disc)?;
            self.files = None;
        }
        Ok(self.keys.as_ref())
    }

    fn entry(&mut self) -> Result<Option<&DiscEntry>, Error> {
        Ok(self.keys()?.and_then(|keys| keys.entry.as_deref()))
    }

    fn step(&mut self, from: Origin) -> Result<Option<Candidate>, Error> {
        let volume_key = match from {
            Origin::KeptVolumeKey => self.kept_volume_key.map(|key| Found {
                key,
                from_entry: false,
            }),
            Origin::MediaKey => self.derived_volume_key()?,
            Origin::EntryVolumeKey => self.entry()?.and_then(|entry| entry.vuk).map(from_entry),
            Origin::EntryKeys => {
                let given = self
                    .entry()?
                    .filter(|entry| !(entry.unit_keys.is_empty() && entry.title_keys.is_empty()));
                return Ok(given.map(|entry| Candidate {
                    from,
                    unit_keys: entry.unit_keys.clone(),
                    title_keys: entry.title_keys.clone(),
                    volume_key: None,
                }));
            }
        };
        let sealed = self.disc.enc_title_keys();
        Ok(volume_key.map(|found| Candidate {
            from,
            unit_keys: (1..)
                .zip(sealed)
                .map(|(number, key)| (number, decrypt_unit_key(&found.key, key)))
                .collect(),
            title_keys: Vec::new(),
            volume_key: Some(found),
        }))
    }

    fn derived_volume_key(&mut self) -> Result<Option<Found>, Error> {
        // Nothing can tell whether the entry's volume key is right, so its media key follows it,
        // which costs little. The MKB does not.
        let second = self.entry_first && self.entry()?.is_some_and(|entry| entry.vuk.is_some());
        if second && self.entry()?.is_none_or(|entry| entry.media_key.is_none()) {
            return Ok(None);
        }
        let parts = match self.media_key()? {
            Ok(media_key) => self.volume_id()?.map(|id| (media_key, id)),
            Err(missing) => Err(missing),
        };
        Ok(match parts {
            Ok((media_key, id)) => Some(Found {
                key: derive_vuk(&media_key.key, &id.key),
                from_entry: media_key.from_entry || id.from_entry,
            }),
            Err(missing) => {
                self.missing = (!second).then_some(missing);
                None
            }
        })
    }
}

fn from_entry(key: [u8; 16]) -> Found {
    Found {
        key,
        from_entry: true,
    }
}

// An error, a Stop or key files that cannot be read, is the last item.
impl Iterator for Candidates<'_> {
    type Item = Result<Candidate, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(from) = self.steps.next() {
            let found = self.step(*from).transpose();
            if let Some(Err(_)) = found {
                self.steps = Default::default();
            }
            if found.is_some() {
                return found;
            }
        }
        None
    }
}

#[cfg(test)]
#[path = "candidates_tests.rs"]
mod tests;
