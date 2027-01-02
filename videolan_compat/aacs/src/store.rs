//! Where a user keeps key files, and what is kept from one disc to the next: keys that were
//! worked out, revocation lists, and the number of this device. The places and the form of the
//! files are those of libaacs, so that both find what the other wrote.

use aacs::keydb::KeyDb;
use std::ffi::OsString;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

use crate::file::Handle;
use crate::log;

struct Dirs {
    config: Option<PathBuf>,
    cache: Option<PathBuf>,
    // For every user of the machine.
    system: Vec<PathBuf>,
}

impl Dirs {
    #[cfg(not(test))]
    fn get() -> Self {
        Self::from(|name| std::env::var_os(name))
    }

    fn from(var: impl Fn(&str) -> Option<OsString>) -> Self {
        let path = |name| var(name).filter(|v| !v.is_empty()).map(PathBuf::from);
        let home = |below| path("HOME").map(|home| home.join(below));
        let mut dirs = if cfg!(windows) {
            Dirs {
                config: path("APPDATA"),
                cache: path("APPDATA"),
                system: path("ProgramData").into_iter().collect(),
            }
        } else if cfg!(target_vendor = "apple") {
            Dirs {
                config: home("Library/Preferences"),
                cache: home("Library/Caches"),
                system: vec!["/Library/Preferences".into()],
            }
        } else {
            let system = path("XDG_CONFIG_DIRS").unwrap_or("/etc/xdg".into());
            Dirs {
                config: path("XDG_CONFIG_HOME").or_else(|| home(".config")),
                cache: path("XDG_CACHE_HOME").or_else(|| home(".cache")),
                system: std::env::split_paths(&system).collect(),
            }
        };
        dirs.config = path("AACS_HOME").or(dirs.config);
        dirs
    }

    fn config_file(&self, name: &str) -> Option<PathBuf> {
        Some(self.config.as_ref()?.join("aacs").join(name))
    }

    fn cache_file(&self, name: &str) -> Option<PathBuf> {
        Some(self.cache.as_ref()?.join("aacs").join(name))
    }

    // The file `name` of the user, and the first there is of the machine.
    fn open_all(&self, name: &str) -> impl Iterator<Item = Handle> {
        let of_user = self
            .config_file(name)
            .and_then(|path| Handle::open(&path, c"r"));
        let mut system = self.system.iter().map(|dir| dir.join("aacs").join(name));
        let of_system = system.find_map(|path| Handle::open(&path, c"r"));
        of_user.into_iter().chain(of_system)
    }
}

// Tests keep theirs in a folder of their own.
#[cfg(test)]
thread_local! {
    pub static TEST_HOME: std::cell::RefCell<PathBuf> = std::cell::RefCell::default();
}

#[cfg(test)]
impl Dirs {
    fn get() -> Self {
        let home = TEST_HOME.with_borrow(PathBuf::clone);
        let dir = |name| (!home.as_os_str().is_empty()).then(|| home.join(name));
        Dirs {
            config: dir("config"),
            cache: dir("cache"),
            system: dir("system").into_iter().collect(),
        }
    }
}

/// The keys of the user for `disc`: of the file `given`, or without one of those in the usual
/// places. `None` when there is no key file at all.
pub fn keys(given: Option<&Path>, disc: &[u8; 20]) -> Option<KeyDb> {
    let dirs = Dirs::get();
    let mut keys = KeyDb::default();
    let mut found = false;
    let files: Vec<Handle> = match given {
        Some(path) => Handle::open(path, c"r").into_iter().collect(),
        None => dirs.open_all("KEYDB.cfg").collect(),
    };
    for file in files {
        found |= keys.read(BufReader::new(file), disc).is_ok();
    }
    for file in dirs.open_all("ProcessingDeviceKeysSimple.txt") {
        found |= keys.read_processing_keys(BufReader::new(file)).is_ok();
    }
    for file in dirs.open_all("HostKeyCertificate.txt") {
        found |= keys.read_host_cert(BufReader::new(file)).is_ok();
    }
    if !found {
        log::error(format_args!("no key file found"));
    }
    found.then_some(keys)
}

// All of the file at `path`, `None` when it is longer than `most` bytes.
fn read(path: Option<PathBuf>, most: u64) -> Option<Vec<u8>> {
    let mut data = Vec::new();
    let file = Handle::open(&path?, c"r")?;
    file.take(most + 1).read_to_end(&mut data).ok()?;
    (data.len() as u64 <= most).then_some(data)
}

// What cannot be written is worked out again the next time.
fn write(path: Option<PathBuf>, data: &[u8]) {
    let Some(path) = path else { return };
    let dir = path.parent().map(std::fs::create_dir_all);
    let wrote = Handle::open(&path, c"w").and_then(|mut file| file.write(data));
    if dir.is_some_and(|made| made.is_err()) || wrote.is_none() {
        log::info(format_args!("cannot write to the cache"));
    }
}

/// The name of a number in the cache.
pub fn hex(number: &[u8; 20]) -> String {
    number.iter().map(|b| format!("{b:02x}")).collect()
}

fn key_file(kind: &str, disc: &[u8; 20]) -> Option<PathBuf> {
    Dirs::get().cache_file(&format!("{kind}/{}", hex(disc)))
}

/// The key `kind` ("mk", "vid", "vuk", or "rdk" and a drive) of `disc` from an earlier time.
pub fn cached_key(kind: &str, disc: &[u8; 20]) -> Option<[u8; 16]> {
    let data = read(key_file(kind, disc), 64)?;
    let digits = std::str::from_utf8(data.get(..32)?).ok()?;
    Some(u128::from_str_radix(digits, 16).ok()?.to_be_bytes())
}

pub fn cache_key(kind: &str, disc: &[u8; 20], key: &[u8; 16]) {
    let digits = format!("{:032x}", u128::from_be_bytes(*key));
    write(key_file(kind, disc), digits.as_bytes());
}

// Far more than all the revoked devices of the world.
const MAX_LIST: u64 = 16 << 20;

/// The revocation list `name` ("hrl" or "drl") with its version.
pub fn cached_list(name: &str) -> Option<(u32, Vec<u8>)> {
    let data = read(Dirs::get().cache_file(name), MAX_LIST)?;
    let (version, rest) = data.split_first_chunk()?;
    let (len, list) = rest.split_first_chunk()?;
    (u32::from_ne_bytes(*len) as usize == list.len())
        .then(|| (u32::from_ne_bytes(*version), list.to_vec()))
}

pub fn cache_list(name: &str, version: u32, list: &[u8]) {
    let len = list.len() as u32;
    let data = [&version.to_ne_bytes()[..], &len.to_ne_bytes(), list].concat();
    write(Dirs::get().cache_file(name), &data);
}

/// A random number that stays the same: online content that was stored is tied to it.
pub fn binding_id() -> [u8; 16] {
    let path = Dirs::get().config_file("device_binding_id");
    let kept = read(path.clone(), 64);
    if let Some((len, id)) = kept.as_deref().and_then(<[u8]>::split_first_chunk)
        && u32::from_ne_bytes(*len) == 16
        && let Ok(id) = id.try_into()
    {
        return id;
    }
    let id = random();
    write(path, &[&16u32.to_ne_bytes()[..], &id].concat());
    id
}

pub fn random() -> [u8; 16] {
    let mut out = [0; 16];
    getrandom::fill(&mut out).expect("the system has random numbers");
    out
}

#[cfg(test)]
#[test]
fn the_usual_places_follow_the_variables_of_the_system() {
    let of = |vars: &[(&str, &str)]| {
        Dirs::from(|name| {
            let var = vars.iter().find(|v| v.0 == name);
            var.map(|v| v.1.into())
        })
    };
    let none = of(&[]);
    assert!(none.config.is_none() && none.cache.is_none());
    let own = of(&[("HOME", "/h"), ("APPDATA", "/h"), ("AACS_HOME", "/keys")]);
    assert_eq!(
        own.config_file("KEYDB.cfg"),
        Some("/keys/aacs/KEYDB.cfg".into())
    );
    let home = of(&[("HOME", "/h"), ("APPDATA", "/h"), ("AACS_HOME", "")]);
    let (config, cache) = (home.config.expect("config"), home.cache.expect("cache"));
    assert!(config.starts_with("/h") && cache.starts_with("/h"));
    if cfg!(target_os = "linux") {
        assert_eq!(config, Path::new("/h/.config"));
        assert_eq!(cache, Path::new("/h/.cache"));
        assert_eq!(home.system, [Path::new("/etc/xdg")]);
        let xdg = of(&[
            ("XDG_CONFIG_HOME", "/c"),
            ("XDG_CACHE_HOME", "/d"),
            ("XDG_CONFIG_DIRS", "/a:/b"),
        ]);
        assert_eq!(
            (xdg.config, xdg.cache),
            (Some("/c".into()), Some("/d".into()))
        );
        assert_eq!(xdg.system, [Path::new("/a"), Path::new("/b")]);
    }
    if cfg!(target_vendor = "apple") {
        assert_eq!(config, Path::new("/h/Library/Preferences"));
    }
}
