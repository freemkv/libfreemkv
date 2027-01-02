//! The key files of a program that works out the keys of a disc itself, as libaacs does.

use std::borrow::Cow;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::candidates::{Candidates, Kept, Keys};
use crate::keydb::{KeydbRead, KeydbSource};
use crate::keydb_format::{DiscEntry, KeydbHostCert, rank_host_certs};
use crate::keydb_index::KeydbIndex;
use crate::source::{Halt, ResolveCtx};
use crate::{Error, exact_hex, halt};
use aacs::hex::strip_hex_prefix;
use aacs::types::HostCert;

// Far more than a list of processing keys or a certificate needs.
const MAX_SMALL_FILE: u64 = 1 << 20;

/// A file with keys, by its kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyFile {
    /// A `KEYDB.cfg`.
    Keydb(PathBuf),
    /// A list with a processing key at the start of each line.
    ProcessingKeys(PathBuf),
    /// One AACS 1.0 host certificate: its private key on the first line, itself on the second.
    HostCertificate(PathBuf),
}

// Opens a file for the caller. `None`: it is not there.
type Open = dyn Fn(&Path) -> io::Result<Option<Box<dyn Read>>> + Send + Sync;

/// Key files that are used together. Their device keys, processing keys and host certificates add
/// up. Of the entries for a disc the last one read counts, and nothing of those before it.
///
/// This is no [`KeySource`](crate::source::KeySource), as it gives out media keys and volume
/// keys: neither belongs to what a key service gets or gives.
pub struct KeyFiles {
    keydbs: Vec<KeydbSource>,
    lists: Vec<PathBuf>,
    certificates: Vec<PathBuf>,
    // In place of the system.
    open: Option<Box<Open>>,
}

impl KeyFiles {
    /// The files in the order in which they are read. One that is not there is passed over.
    pub fn new(files: impl IntoIterator<Item = KeyFile>) -> Self {
        let (mut keydbs, mut lists, mut certificates) = (Vec::new(), Vec::new(), Vec::new());
        for file in files {
            match file {
                KeyFile::Keydb(path) => keydbs.push(KeydbSource::new(path)),
                KeyFile::ProcessingKeys(path) => lists.push(path),
                KeyFile::HostCertificate(path) => certificates.push(path),
            }
        }
        Self {
            keydbs,
            lists,
            certificates,
            open: None,
        }
    }

    /// As [`new`](Self::new), but every file is opened with `open`, which gives `None` for one that
    /// is not there. What it gives is read once from start to end, on the calling thread: a Stop is
    /// seen before each `KEYDB.cfg`, not within one. No file is kept, so each call reads them again.
    pub fn with_open(
        files: impl IntoIterator<Item = KeyFile>,
        open: impl Fn(&Path) -> io::Result<Option<Box<dyn Read>>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            open: Some(Box::new(open)),
            ..Self::new(files)
        }
    }

    /// The keys for `disc` that the files, its MKB and its Volume ID lead to, in the order of
    /// libaacs: the volume key that was kept; the media key with the Volume ID, each from the
    /// disc or else from its entry; the volume key of the entry; its unit keys.
    ///
    /// Nothing is read before it is needed. A `KEYDB.cfg` is not read again while it is unchanged,
    /// but for [`with_open`](Self::with_open).
    pub fn candidates<'a>(&'a self, disc: &'a dyn ResolveCtx, kept: Kept) -> Candidates<'a> {
        Candidates::disc_first(self, disc, kept)
    }

    /// The keys of the files for `disc`. `None` when none of the files is there. An error is a
    /// Stop, or files of which none can be read.
    pub(crate) fn read(&self, disc: &dyn ResolveCtx) -> Result<Option<Keys<'static>>, Error> {
        let (mut device_keys, mut processing_keys, mut entry) = (Vec::new(), Vec::new(), None);
        let mut seen = Seen::default();
        for keydb in &self.keydbs {
            if let Some(read) = seen.note(self.keydb(keydb, disc))? {
                let keys = read.keys(disc.disc_hash());
                device_keys.extend_from_slice(&keys.device_keys);
                processing_keys.extend_from_slice(&keys.processing_keys);
                let given = keys.entry.map(|entry| Cow::Owned(entry.into_owned()));
                entry = given.or(entry);
            }
        }
        for path in &self.lists {
            let text = seen.note(self.small_file(path))?.unwrap_or_default();
            processing_keys.extend(text.lines().filter_map(bytes_at_start::<16>));
        }
        for path in &self.certificates {
            seen.note(self.small_file(path))?;
        }
        Ok(seen.any_or_fault()?.then(|| Keys {
            entry,
            processing_keys: processing_keys.into(),
            device_keys: device_keys.into(),
        }))
    }

    /// Every host certificate of the files, best first. The only error is a Stop.
    pub fn host_certs(&self, halt: Option<&Halt>) -> Result<Vec<HostCert>, Error> {
        let (mut certs, mut seen) = (Vec::new(), Seen::default());
        for keydb in &self.keydbs {
            let read = match self.open {
                None => keydb.read_host_certs(halt),
                // No disc has an empty hash.
                Some(_) => self
                    .keydb_once(keydb, "", halt)
                    .map(|(index, _)| index.keys.host_certs),
            };
            let read = seen.note(keydb.verdict(read))?;
            certs.extend(read.unwrap_or_default());
        }
        for path in &self.certificates {
            let text = seen.note(self.small_file(path))?;
            certs.extend(text.as_deref().and_then(host_certificate));
        }
        Ok(rank_host_certs(&certs))
    }

    // What the keydb has for `disc`, `None` when it is not there.
    fn keydb(
        &self,
        keydb: &KeydbSource,
        disc: &dyn ResolveCtx,
    ) -> Result<Option<KeydbRead>, Error> {
        keydb.verdict(match self.open {
            None => keydb.read_for(disc),
            Some(_) => self
                .keydb_once(keydb, disc.disc_hash(), disc.halt())
                .map(|(index, entry)| KeydbRead::File(Arc::new(index), entry.map(Box::new))),
        })
    }

    fn keydb_once(
        &self,
        keydb: &KeydbSource,
        hash: &str,
        halt: Option<&Halt>,
    ) -> io::Result<(KeydbIndex, Option<DiscEntry>)> {
        if let Some(halt) = halt {
            halt::check(halt)?;
        }
        keydb.read_once(self.open(keydb.path())?, hash)
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn Read>> {
        match &self.open {
            None => Ok(Box::new(std::fs::File::open(path)?)),
            Some(open) => open(path)?.ok_or_else(|| io::ErrorKind::NotFound.into()),
        }
    }

    // The text of a small file, `None` when it is not there.
    fn small_file(&self, path: &Path) -> Result<Option<String>, Error> {
        let mut bytes = Vec::new();
        let read = self
            .open(path)
            .and_then(|file| file.take(MAX_SMALL_FILE + 1).read_to_end(&mut bytes));
        let reason = match read {
            Ok(_) if bytes.len() as u64 <= MAX_SMALL_FILE => {
                return Ok(Some(String::from_utf8_lossy(&bytes).into_owned()));
            }
            Ok(_) => "it is too large".to_string(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => e.to_string(),
        };
        let path = path.display().to_string();
        tracing::warn!(target: "freemkv::keysource", path, reason, "a key file could not be read");
        Err(Error::KeydbLoad { path })
    }
}

// What came of the files so far.
#[derive(Default)]
struct Seen {
    any: bool,
    fault: Option<Error>,
}

impl Seen {
    // One file that cannot be read does not cost the others: only a Stop ends it here.
    fn note<T>(&mut self, read: Result<Option<T>, Error>) -> Result<Option<T>, Error> {
        match read {
            Err(Error::Halted) => Err(Error::Halted),
            Err(e) => {
                self.fault.get_or_insert(e);
                Ok(None)
            }
            Ok(read) => {
                self.any |= read.is_some();
                Ok(read)
            }
        }
    }

    fn any_or_fault(self) -> Result<bool, Error> {
        match self.fault {
            Some(e) if !self.any => Err(e),
            _ => Ok(self.any),
        }
    }
}

// The `N` bytes at the start of a line, whatever comes after them.
fn bytes_at_start<const N: usize>(line: &str) -> Option<[u8; N]> {
    exact_hex(strip_hex_prefix(line.trim_start()).get(..2 * N)?)
}

fn host_certificate(text: &str) -> Option<KeydbHostCert> {
    let mut lines = text.lines();
    let private_key = bytes_at_start(lines.next()?)?;
    let certificate = bytes_at_start::<92>(lines.next()?)?;
    Some(KeydbHostCert {
        cert: HostCert {
            private_key,
            certificate: certificate.to_vec(),
            private_key_v2: None,
            certificate_v2: None,
        },
        revoked_at_mkb: None,
    })
}

#[cfg(test)]
#[path = "key_files_tests.rs"]
mod tests;
