//! What a key source is, and what it is told about a disc.

use std::any::Any;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::Error;
use aacs::types::{HostCert, UnitKey, Vid};

/// The fewest content samples a key service is asked with. It knows a key by the samples that the
/// key decrypts, and with too few another key can match by chance.
pub const MIN_SAMPLE_UNITS: usize = 8;

/// A stop flag: every wait under it ends soon after it is set. Clones share it.
pub type Halt = Arc<AtomicBool>;

/// Hears that an operation goes on.
pub trait Progress: Send + Sync {
    /// Bytes moved, or an answer came.
    fn bump(&self);
    /// A request is under way, which can take long without a byte, until the value is dropped.
    fn busy(&self) -> Box<dyn Any>;
}

/// A file of the disc.
pub struct DiscFile {
    /// Its name, without the folder.
    pub name: String,
    /// Its size.
    pub bytes: u64,
    /// Its bytes: all of them, or an error.
    pub data: Box<dyn Read + Send>,
}

/// A disc as a key source sees it. A source calls only what it needs.
pub trait ResolveCtx {
    /// The SHA-1 of the disc's key file, as `0x` and hex digits.
    fn disc_hash(&self) -> &str;
    /// The Volume ID. `None` when it is not known: no Volume Unique Key can be derived then.
    fn vid(&self) -> Option<Vid>;
    /// The Media Key Block, empty when it was not read.
    fn mkb(&self) -> &[u8];
    /// The encrypted title keys of the key file, in its order.
    fn enc_title_keys(&self) -> &[[u8; 16]];
    /// Up to `n` encrypted units of the content, of 6144 bytes each.
    fn samples(&self, n: usize) -> Vec<Vec<u8>>;
    /// The key file (`Unit_Key_RO.inf`, or `VTKF*.AACS` of an HD DVD), empty when it was not read.
    fn unit_key_ro(&self) -> &[u8] {
        &[]
    }
    /// Every file `*.svm` of the disc's `BDSVM` folder (BD+), not those of `BDSVM/BACKUP`.
    ///
    /// Call it only for a service that asks for them, and once: they can be 256 MiB. Those of a
    /// drive are read here. Those of an image or a folder are read as their `data` is, which may
    /// be later and on another thread.
    fn bdplus_files(&self) -> Result<Vec<DiscFile>, Error> {
        Ok(Vec::new())
    }
    /// The flag that stops the operation, if it can be stopped.
    fn halt(&self) -> Option<&Halt> {
        None
    }
    /// Who hears that the operation goes on, if anyone does.
    fn progress(&self) -> Option<Arc<dyn Progress>> {
        None
    }
}

/// Why a source did not derive every key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Miss {
    /// It has a Media Key, and the Volume ID is not known. Also for a disc that it does not know.
    NoVid,
    /// It has nothing to derive a key from.
    NoDerivableKey,
}

/// What a source has for the disc, without any key: safe to log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MatchedEntry {
    pub has_vuk: bool,
    pub has_unit_keys: bool,
    pub unit_keys_len: usize,
    pub has_media_key: bool,
    /// The entry itself has a Volume ID.
    pub has_keydb_vid: bool,
    /// The number of encrypted title keys of the disc.
    pub enc_title_keys_len: usize,
    /// There is a Volume ID, of the disc or of the entry.
    pub vid_available: bool,
}

/// The keys a source has for a disc, and why it has no more.
#[derive(Debug, Clone, Default)]
pub struct UnitKeyResolution {
    pub keys: Vec<UnitKey>,
    /// The source knows the disc, with or without a key for it. Keys can be there without: a
    /// keydb's processing and device keys are for any disc.
    pub matched: bool,
    /// Why keys are missing. [`Miss::NoVid`] can stand beside keys: the Volume ID would give more.
    pub miss: Option<Miss>,
    /// What the source has for a disc that it knows.
    pub matched_entry: Option<MatchedEntry>,
    /// How many discs the source knows, if it can tell.
    pub store_entries: Option<usize>,
}

/// Where Unit Keys come from: a file, or a service.
pub trait KeySource {
    /// The Unit Keys of the disc. None is "no key here", an error is a source that did not answer.
    fn get_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error>;

    /// The same, and why there are no more. By default it does not say whether the disc is known.
    fn resolve_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<UnitKeyResolution, Error> {
        Ok(UnitKeyResolution {
            keys: self.get_unit_keys(ctx)?,
            ..Default::default()
        })
    }

    /// The keys of the disc's AACS 2.1 forensic segments: all of them in order, or none. Element
    /// `i` has the `idx` `i` and is for the segments of index `i + 1`.
    fn get_fmts_indexes(&self, _ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error> {
        Ok(Vec::new())
    }

    /// The certificates with which a drive gives out the Volume ID, best first. The only error is
    /// [`Error::Halted`]: a source that cannot be read has no certificate.
    fn host_certs(&self, _halt: Option<&Halt>) -> Result<Vec<HostCert>, Error> {
        Ok(Vec::new())
    }

    /// The name of this kind of source in a log.
    fn label(&self) -> &'static str {
        "source"
    }

    /// Whether the answer depends on the samples. Such a source is asked with at least
    /// [`MIN_SAMPLE_UNITS`], and again with those of each part of the disc that no key opens.
    /// Another is asked once.
    fn answer_depends_on_samples(&self) -> bool {
        true
    }

    /// Whether the last lookup failed without any answer. Only then is it worth a second try.
    fn last_failure_was_transport(&self) -> bool {
        false
    }

    /// Whether the source makes use of the Volume ID, so that it may find more keys with it.
    fn uses_vid(&self) -> bool {
        false
    }
}
