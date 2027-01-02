//! An open disc: its AACS files, and the way from the keys of the user to those of its content.

use aacs::cci;
use aacs::derive::{self, derive_media_key_from_dk, derive_media_key_from_pk};
use aacs::inf::{self, ContentCert, UnitKeyFile};
use aacs::keydb::{DiscKeys, KeyDb};
use aacs::login::{DiscKind, Unlocked, bus_encryption_capable};
use aacs::mkb::{self, AacsVersion, Revoked};
use std::ffi::{CString, c_int, c_void};
use std::io::{Read, Seek, SeekFrom};
use std::path::{MAIN_SEPARATOR_STR, PathBuf};
use udf::{FileSectorSource, UdfFs};

use crate::drive::{Certs, Drive, disc_authority};
use crate::file::{FileOpen2, Handle};
use crate::{log, store};

pub const CORRUPTED_DISC: c_int = -1;
pub const NO_CONFIG: c_int = -2;
pub const NO_PK: c_int = -3;
pub const NO_CERT: c_int = -4;
pub const CERT_REVOKED: c_int = -5;
pub const MMC_OPEN: c_int = -6;
pub const MMC_FAILURE: c_int = -7;
pub const UNSUPPORTED_DISC: c_int = -10;

/// Where the files of the disc are.
#[derive(Default)]
pub enum Files {
    #[default]
    Nowhere,
    Folder(PathBuf),
    Image(Box<(FileSectorSource, UdfFs)>),
    Program(*mut c_void, FileOpen2),
}

// SAFETY: the library never looks behind the handle of the program, it only gives it back to the
// program's own function, and the lock around the disc lets one thread do so at a time.
unsafe impl Send for Files {}

impl Files {
    /// The folder or the image at `path`.
    pub fn at(path: PathBuf) -> Self {
        let image = || {
            let mut image = FileSectorSource::open(&path).ok()?;
            let fs = udf::read_filesystem(&mut image).ok()?;
            Some(Box::new((image, fs)))
        };
        match path.is_file().then(image).flatten() {
            Some(image) => Files::Image(image),
            None => Files::Folder(path),
        }
    }

    // Calls `read` with the file `name`, its parts between slashes, and its size.
    fn with<T>(
        &mut self,
        name: &str,
        read: impl FnOnce(&mut dyn Read, u64) -> Option<T>,
    ) -> Option<T> {
        let mut file = match self {
            Files::Nowhere => None,
            Files::Folder(path) => Handle::open(&path.join(name), c"rb"),
            Files::Program(handle, open) => {
                let name = CString::new(name.replace('/', MAIN_SEPARATOR_STR)).ok()?;
                // SAFETY: the program gave this function and this handle to be called together.
                Handle::new(unsafe { open(*handle, name.as_ptr()) })
            }
            Files::Image(image) => {
                let (image, fs) = &mut **image;
                let mut file = fs.open(image, name).ok()?;
                let size = file.seek(SeekFrom::End(0)).ok()?;
                file.rewind().ok()?;
                return read(&mut file, size);
            }
        }?;
        let size = file.size()?;
        read(&mut file, size)
    }

    /// All of the file `name`.
    pub fn read(&mut self, name: &str) -> Option<Vec<u8>> {
        self.with(name, |file, size| {
            let mut data = Vec::new();
            file.take(size).read_to_end(&mut data).ok()?;
            (!data.is_empty() && data.len() as u64 == size).then_some(data)
        })
    }

    // The records of the MKB file `name`, without the zeros after them, which can be 100 MB, and
    // whether none is lost, as far as can be seen.
    fn read_mkb(&mut self, name: &str) -> Option<(Vec<u8>, bool)> {
        self.with(name, |file, size| {
            let size = size.min(MAX_MKB);
            let mut data = Vec::new();
            // Where the first record starts that was not seen whole.
            let mut next = 0;
            while let Err(need) = mkb::mkb_prefix_end(&data[next..]) {
                let need = next + need;
                let more = size.min(need as u64).saturating_sub(data.len() as u64);
                Read::take(&mut *file, more).read_to_end(&mut data).ok()?;
                if data.len() < need {
                    break;
                }
                next = need - 4;
            }
            let end = mkb::mkb_content_len(&data);
            // A lost block is zeros in an image, like the end: what follows tells them apart.
            let more = size.min((end + LOST_BLOCK) as u64);
            let more = more.saturating_sub(data.len() as u64);
            let read = Read::take(&mut *file, more).read_to_end(&mut data);
            let whole = read.is_ok() && data[end..].iter().all(|&b| b == 0);
            data.truncate(end);
            (!data.is_empty()).then_some((data, whole))
        })
    }
}

// The most that is read of an MKB. A real one has a few megabytes of records.
const MAX_MKB: u64 = 64 << 20;
// Past the 32 sectors that a Blu-ray or an HD DVD loses together.
const LOST_BLOCK: usize = 33 * udf::SECTOR_BYTES;

/// How the content is decrypted.
pub enum Content {
    /// The key of each unit of a Blu-ray as far as it is known, none when they are not needed, and
    /// the key of what the drive puts on top, if it does.
    Units(Vec<Option<[u8; 16]>>, Option<[u8; 16]>),
    HdDvd,
}

#[derive(Default)]
pub struct Disc {
    pub files: Files,
    /// The path that the program opened, also without the files being there.
    pub path: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub caching: bool,
    /// The SHA-1 of the key file.
    pub id: Option<[u8; 20]>,
    version: Option<AacsVersion>,
    /// The content certificate, if the authority signed it.
    pub cert: Option<ContentCert>,
    pub units: Option<UnitKeyFile>,
    hd_dvd: bool,
    mkb_version: Option<u32>,
    // `None` until it was looked for.
    keys: Option<Option<KeyDb>>,
    pub media_key: Option<[u8; 16]>,
    pub volume_id: Option<[u8; 16]>,
    pub volume_key: Option<[u8; 16]>,
    // The media key or the volume ID is from the entry of the disc in the key file, which can be
    // wrong: what follows from it is not kept.
    from_entry: bool,
    pub serial: Option<[u8; 16]>,
    // What the login to the drive gave. It is tried once: too many can hang a drive.
    login: Option<Result<Unlocked, c_int>>,
    // The certificate of the drive, if it gives it out without a login. `None` until it was asked.
    drive_cert: Option<Result<Option<[u8; 92]>, c_int>>,
    pub binding_id: [u8; 16],
    pub nonce: [u8; 16],
}

impl Disc {
    /// No disc yet; `caching` says whether its keys are kept for the next time.
    pub fn new(caching: bool) -> Self {
        Disc {
            caching,
            ..Disc::default()
        }
    }

    /// Reads the AACS files and works out the keys of the content.
    pub fn open(&mut self) -> Result<Content, c_int> {
        if let Some(titles) = self.hd_dvd_file("VTKF000.AACS") {
            self.hd_dvd = true;
            self.id = Some(inf::disc_hash(&titles));
            return match self.volume_key() {
                Err(e) if self.entry().is_none_or(|d| d.title_keys.is_empty()) => Err(e),
                _ => Ok(Content::HdDvd),
            };
        }
        let cert = ["AACS/Content000.cer", "AACS/Content001.cer"];
        if let Some(file) = cert.iter().find_map(|name| self.files.read(name)) {
            let cert = inf::parse_content_cert(&file);
            // The files have the form that it says, signed or not.
            self.version = cert.as_ref().map(|cert| cert.version);
            self.cert = cert.filter(|_| disc_authority().signed_content_cert(&file));
        }
        let version = self.version();
        // A key of zeros lay in a sector that an image lost: the copy may have it.
        let parse = |data: &[u8]| inf::parse_unit_key_ro(data, version);
        let whole = |units: &UnitKeyFile| units.encrypted_keys.iter().all(|key| key.1 != [0; 16]);
        let name = "Unit_Key_RO.inf";
        let units = self.either(name, |data| parse(data).filter(whole));
        let Some(units) = units.or_else(|| self.either(name, parse)) else {
            log::error(format_args!("cannot read AACS/Unit_Key_RO.inf"));
            return Err(CORRUPTED_DISC);
        };
        self.id = Some(units.disc_hash);
        let sealed: Vec<_> = units.encrypted_keys.iter().map(|key| key.1).collect();
        self.units = Some(units);
        let keys = self.unit_keys(&sealed)?;
        Ok(Content::Units(keys, self.bus_key()?))
    }

    fn version(&self) -> AacsVersion {
        self.version.unwrap_or(AacsVersion::V10)
    }

    fn unit_keys(&mut self, sealed: &[[u8; 16]]) -> Result<Vec<Option<[u8; 16]>>, c_int> {
        if sealed.is_empty() {
            return Ok(Vec::new());
        }
        let missing = match self.volume_key() {
            Ok(key) => {
                let keys = sealed
                    .iter()
                    .map(|unit| Some(derive::decrypt_unit_key(&key, unit)));
                return Ok(keys.collect());
            }
            Err(e) => e,
        };
        if let Some(entry) = self.entry() {
            let key = |unit| entry.unit_keys.iter().find(|key| key.0 == unit);
            let units = (1..).take(sealed.len());
            let given: Vec<_> = units.map(|unit| key(unit).map(|key| key.1)).collect();
            if given.iter().any(Option::is_some) {
                return Ok(given);
            }
        }
        let version = self.version();
        let clear = (1..=sealed.len()).all(|unit| {
            let usage = self.usage_file(unit);
            usage.is_some_and(|data| cci::is_unencrypted(&data, version))
        });
        if clear { Ok(Vec::new()) } else { Err(missing) }
    }

    // What `parse` makes of the file `name`, or of its copy.
    fn either<T>(&mut self, name: &str, parse: impl Fn(&[u8]) -> Option<T>) -> Option<T> {
        let paths = [format!("AACS/{name}"), format!("AACS/DUPLICATE/{name}")];
        let mut files = paths.iter().filter_map(|path| self.files.read(path));
        files.find_map(|data| parse(&data))
    }

    fn hd_dvd_file(&mut self, name: &str) -> Option<Vec<u8>> {
        let paths = [format!("AACS/{name}"), format!("AACS_BAK/{name}")];
        paths.iter().find_map(|path| self.files.read(path))
    }

    /// The usage file of a CPS unit, from 1: what may be done with its titles.
    pub fn usage_file(&mut self, unit: usize) -> Option<Vec<u8>> {
        self.either(&format!("CPSUnit{unit:05}.cci"), |data| {
            (data.len() >= udf::SECTOR_BYTES).then(|| data.to_vec())
        })
    }

    fn mkb(&mut self) -> Option<Vec<u8>> {
        let names = match self.hd_dvd {
            true => ["AACS/MKBROM.AACS", "AACS_BAK/MKBROM.AACS"],
            false => ["AACS/MKB_RO.inf", "AACS/DUPLICATE/MKB_RO.inf"],
        };
        let mut cut = None;
        for name in names {
            match self.files.read_mkb(name) {
                Some((mkb, true)) => return Some(mkb),
                Some((mkb, false)) => cut = cut.or(Some(mkb)),
                None => {}
            }
        }
        cut
    }

    pub fn mkb_version(&mut self) -> u32 {
        if self.mkb_version.is_none() {
            self.mkb_version = self.mkb().and_then(|data| mkb::mkb_version(&data));
        }
        self.mkb_version.unwrap_or(0)
    }

    fn keys(&mut self) -> Option<&KeyDb> {
        let (file, disc) = (self.key_file.as_deref(), self.id.unwrap_or_default());
        let keys = self.keys.get_or_insert_with(|| store::keys(file, &disc));
        keys.as_ref()
    }

    // The entry of the disc in the key file.
    fn entry(&mut self) -> Option<&DiscKeys> {
        self.keys()?.disc.as_ref()
    }

    fn cached(&self, kind: &str) -> Option<[u8; 16]> {
        let id = self.id.as_ref().filter(|_| self.caching)?;
        store::cached_key(kind, id)
    }

    fn cache(&self, kind: &str, key: &[u8; 16]) {
        if let Some(id) = self.id.as_ref().filter(|_| self.caching) {
            store::cache_key(kind, id, key);
        }
    }

    /// Works out the media key, unless it is known.
    pub fn media_key(&mut self) -> Result<[u8; 16], c_int> {
        if self.media_key.is_none() {
            self.media_key = self.cached("mk");
        }
        if let Some(key) = self.media_key {
            return Ok(key);
        }
        let key = self.media_key_from_mkb().or_else(|e| {
            let given = self.entry().and_then(|disc| disc.media_key);
            self.from_entry |= given.is_some();
            given.ok_or(e)
        })?;
        Ok(*self.media_key.insert(key))
    }

    fn media_key_from_mkb(&mut self) -> Result<[u8; 16], c_int> {
        let Some(mkb) = self.mkb() else {
            log::error(format_args!("cannot read the media key block"));
            return Err(CORRUPTED_DISC);
        };
        self.mkb_version = mkb::mkb_version(&mkb);
        if self.caching {
            keep_lists(&mkb);
        }
        if self.version() != AacsVersion::V10 {
            log::error(format_args!("no media key for a disc of AACS 2"));
            return Err(UNSUPPORTED_DISC);
        }
        let keys = self.keys().ok_or(NO_CONFIG)?;
        let key = derive_media_key_from_dk(&mkb, &keys.device_keys)
            .or_else(|| derive_media_key_from_pk(&mkb, &keys.processing_keys))
            .ok_or(NO_PK)?;
        self.cache("mk", &key);
        Ok(key)
    }

    /// Gets the volume ID, unless it is known.
    pub fn volume_id(&mut self) -> Result<[u8; 16], c_int> {
        if self.volume_id.is_none() {
            self.volume_id = self.cached("vid");
        }
        if let Some(id) = self.volume_id {
            return Ok(id);
        }
        let id = match self.volume_id_from_drive() {
            Ok(id) => {
                self.cache("vid", &id);
                id
            }
            Err(e) => {
                let given = self.entry().and_then(|disc| disc.volume_id).ok_or(e)?;
                self.from_entry = true;
                given
            }
        };
        Ok(*self.volume_id.insert(id))
    }

    /// Reads the serial number of this copy of the disc, unless it is known.
    pub fn serial(&mut self) -> Result<[u8; 16], c_int> {
        if let Some(serial) = self.serial {
            return Ok(serial);
        }
        let (mut drive, mkb) = self.drive()?;
        let serial = drive.serial(self.certs(&mkb)?)?;
        Ok(*self.serial.insert(serial))
    }

    fn volume_id_from_drive(&mut self) -> Result<[u8; 16], c_int> {
        self.log_in()?.vid.ok_or(MMC_FAILURE)
    }

    fn log_in(&mut self) -> Result<Unlocked, c_int> {
        if let Some(login) = &self.login {
            return login.clone();
        }
        let (mut drive, mkb) = self.drive()?;
        if self.asks_for_bus_encryption() {
            // Now, as macOS would have to unmount the disc for it once more.
            self.drive_cert.get_or_insert(Ok(drive.certificate()));
        }
        let login = drive.log_in(self.certs(&mkb)?);
        self.login.insert(login).clone()
    }

    fn kind(&self) -> DiscKind {
        match self.hd_dvd {
            true => DiscKind::HdDvd,
            false => DiscKind::BluRay,
        }
    }

    // The drive that has the disc, and the MKB of the disc.
    fn drive(&mut self) -> Result<(Drive, Vec<u8>), c_int> {
        self.keys().ok_or(NO_CONFIG)?;
        // Before the drive: macOS unmounts the disc for it.
        let mkb = self.mkb().unwrap_or_default();
        Ok((Drive::of(self.path.as_deref(), self.kind())?, mkb))
    }

    fn certs<'a>(&'a mut self, mkb: &'a [u8]) -> Result<Certs<'a>, c_int> {
        let all = &self.keys().ok_or(NO_CONFIG)?.host_certs;
        Ok(Certs { all, mkb })
    }

    fn drive_cert(&mut self) -> Result<Option<[u8; 92]>, c_int> {
        let (path, kind) = (self.path.as_deref(), self.kind());
        let ask = || Drive::of(path, kind).map(|mut drive| drive.certificate());
        *self.drive_cert.get_or_insert_with(ask)
    }

    /// Whether the drive can encrypt what it sends. `None`: it does not say.
    pub fn bus_capable(&mut self) -> Option<bool> {
        match self.drive_cert() {
            Ok(cert) => cert.as_ref().map(bus_encryption_capable),
            Err(_) => Some(false),
        }
    }

    /// Whether the disc wants the drive to encrypt what it sends of it.
    pub fn asks_for_bus_encryption(&self) -> bool {
        self.cert.as_ref().is_some_and(|cert| cert.bus_encryption)
    }

    // The key to undo that.
    fn bus_key(&mut self) -> Result<Option<[u8; 16]>, c_int> {
        if !self.asks_for_bus_encryption() || self.bus_capable() == Some(false) {
            return Ok(None);
        }
        let Some(cert) = self.drive_cert()? else {
            // A login finds out.
            return Ok(self.log_in().ok().and_then(|login| login.bus_key));
        };
        // The key is that of this disc in this drive.
        let kind = format!("rdk/{}", store::hex(&inf::disc_hash(&cert)));
        match self
            .log_in()
            .and_then(|login| login.bus_key.ok_or(MMC_FAILURE))
        {
            Ok(key) => {
                self.cache(&kind, &key);
                Ok(Some(key))
            }
            Err(e) => self.cached(&kind).map(Some).ok_or(e),
        }
    }

    fn volume_key(&mut self) -> Result<[u8; 16], c_int> {
        let key = match self.cached("vuk") {
            Some(key) => key,
            None => self.volume_key_from_disc().or_else(|e| {
                let given = self.entry().and_then(|disc| disc.volume_key);
                given.ok_or(e)
            })?,
        };
        Ok(*self.volume_key.insert(key))
    }

    fn volume_key_from_disc(&mut self) -> Result<[u8; 16], c_int> {
        let key = derive::derive_vuk(&self.media_key()?, &self.volume_id()?);
        if !self.from_entry {
            self.cache("vuk", &key);
        }
        Ok(key)
    }

    /// The title keys of an HD DVD playlist, each with its number.
    pub fn title_keys(&mut self, playlist: u32) -> Vec<(u32, [u8; 16])> {
        if let Some(key) = self.volume_key {
            let file = self.hd_dvd_file(&format!("VTKF{playlist:03}.AACS"));
            let name = format!("VPLST{playlist:03}.XPL");
            let keys = file.and_then(|file| inf::vtkf_title_keys(&file, &name, &key));
            return keys.unwrap_or_default();
        }
        // The key file knows a disc by the file of its first playlist.
        let entry = self.entry().filter(|_| playlist == 0);
        entry
            .map(|disc| disc.title_keys.clone())
            .unwrap_or_default()
    }
}

const LISTS: [(&str, Revoked); 2] = [("hrl", Revoked::Hosts), ("drl", Revoked::Drives)];

// Keeps the revocation lists of the MKB when they are newer than those from discs before.
fn keep_lists(mkb: &[u8]) {
    let version = mkb::mkb_version(mkb).unwrap_or(0);
    for (name, who) in LISTS {
        let newer = || store::cached_list(name).is_none_or(|(kept, _)| kept < version);
        let filled = mkb::revoked_ids(mkb, who).is_some_and(|ids| !ids.is_empty());
        let signed = || disc_authority().signed_list(mkb, who);
        if filled
            && newer()
            && signed()
            && let Some(list) = mkb::revocation_excerpt(mkb, who)
        {
            store::cache_list(name, version, &list);
        }
    }
}

/// The newest revocation list from the discs so far: its version and its entries.
pub fn kept_list(who: Revoked) -> Option<(u32, Vec<mkb::RevokedIds>)> {
    let (name, _) = LISTS.into_iter().find(|list| list.1 == who)?;
    let (version, list) = store::cached_list(name)?;
    let signed = disc_authority().signed_list(&list, who);
    let list = signed.then_some(list)?;
    Some((version, mkb::revoked_ids(&list, who)?))
}
