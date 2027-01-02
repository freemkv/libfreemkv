//! The C functions of libaacs, for programs that were made for it. The contract of each function
//! is in `include/libaacs/`, the differences that remain in the README.

// What a caller must keep to is the C header's text, once for all.
#![allow(clippy::missing_safety_doc)]

mod disc;
mod drive;
mod file;
mod log;
#[path = "../../shared.rs"]
mod shared;
#[path = "../../shared_drive.rs"]
mod shared_drive;
mod store;
#[cfg(test)]
mod tests;

use aacs::content::{self, ALIGNED_UNIT_LEN, BusCipher, UnitCipher};
use aacs::hddvd::PACK_LEN;
use aacs::mkb::Revoked;
use disc::{Content, Disc, Files, Playlist};
use file::{FileOpen, FileOpen2};
use shared::{guard, path_of};
use std::ffi::{CStr, c_char, c_int, c_void};
use std::path::PathBuf;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, RwLock};

const VERSION: [c_int; 3] = [0, 13, 0];

const SUCCESS: c_int = 0;
const UNKNOWN: c_int = -9;

// By their negative number.
const ERRORS: [&CStr; 11] = [
    c"Success",
    c"Corrupt disc",
    c"Missing configuration file",
    c"No matching processing key",
    c"No valid certificate",
    c"Revoked certificate",
    c"Failed opening MMC device",
    c"MMC failure",
    c"No matching device key",
    c"Error",
    c"Unsupported AACS version",
];

// The number of First Playback in `aacs_select_title`; libaacs takes it, whatever its header says.
const FIRST_PLAY: u32 = 0xFFFF;

const BUS_ENCRYPTION_ENABLED: u32 = 1;
const BUS_ENCRYPTION_CAPABLE: u32 = 2;

// The place of a unit key that was not found yet.
const NOT_KNOWN: usize = usize::MAX;

/// An AACS disc, `AACS` of the header.
pub struct Aacs {
    disc: Mutex<Disc>,
    // Apart from the disc, as threads may decrypt at the same time.
    ciphers: RwLock<Ciphers>,
    // Which of the unit keys is in use.
    unit: AtomicUsize,
}

#[derive(Default)]
enum Ciphers {
    #[default]
    None,
    // And what undoes the encryption of the bus, if there is one.
    Units(Vec<Option<UnitCipher>>, Option<Box<BusCipher>>),
    HdDvd(Mutex<Playlist>),
}

/// `struct aacs_basic_cci` of the header.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct BasicCci {
    epn: u8,
    cci: u8,
    image_constraint: u8,
    digital_only: u8,
    apstb: u8,
    num_titles: u16,
    title_type: [u8; 128],
}

/// `AACS_RL_ENTRY` of the header.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RlEntry {
    range: u16,
    id: [u8; 6],
}

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

// A copy of `items` that the program frees, NULL for none.
fn give_away<T: Copy>(items: &[T]) -> *mut T {
    if items.is_empty() {
        return null_mut();
    }
    // SAFETY: the size is not 0.
    let to: *mut T = unsafe { libc::malloc(size_of_val(items)) }.cast();
    if !to.is_null() {
        // SAFETY: new memory for that many items, and aligned for any of them.
        unsafe { to.copy_from_nonoverlapping(items.as_ptr(), items.len()) };
    }
    to
}

/// A path of the program, `None` for NULL.
///
/// # Safety
/// `path` is NULL or a C string.
unsafe fn path_from(path: *const c_char) -> Option<PathBuf> {
    // SAFETY: the caller's word, and not null.
    let path = (!path.is_null()).then(|| unsafe { CStr::from_ptr(path) })?;
    path_of(path.to_bytes()).ok()
}

fn bytes_or_null<const N: usize>(bytes: Option<&[u8; N]>) -> *const u8 {
    bytes.map_or(null(), |bytes| bytes.as_ptr())
}

impl Aacs {
    fn open(&self, path: Option<PathBuf>, key_file: Option<PathBuf>) -> c_int {
        let mut disc = lock(&self.disc);
        let files = match std::mem::take(&mut disc.files) {
            files @ Files::Program(..) => files,
            _ => path.clone().map_or(Files::Nowhere, Files::at),
        };
        // Nothing of a disc that was open before is true for this one.
        *disc = Disc::new(disc.caching);
        (disc.files, disc.path, disc.key_file) = (files, path, key_file);
        let (ciphers, error) = match disc.open() {
            Ok(Content::Units(keys, bus)) => {
                let keys = keys.iter().map(|key| key.as_ref().map(UnitCipher::new));
                let bus = bus.as_ref().map(|key| Box::new(BusCipher::new(key)));
                (Ciphers::Units(keys.collect(), bus), SUCCESS)
            }
            Ok(Content::HdDvd) => (Ciphers::HdDvd(Mutex::default()), SUCCESS),
            Err(error) => (Ciphers::None, error),
        };
        let mut current = self.ciphers.write().unwrap_or_else(PoisonError::into_inner);
        *current = ciphers;
        self.unit.store(NOT_KNOWN, Ordering::Relaxed);
        drop(current);
        if error == SUCCESS {
            log::info(format_args!("disc opened"));
        } else {
            log::error(format_args!("cannot open the disc: error {error}"));
        }
        error
    }

    fn select(&self, title: u32) {
        let mut disc = lock(&self.disc);
        let ciphers = self.ciphers.read().unwrap_or_else(PoisonError::into_inner);
        if let Ciphers::HdDvd(playlist) = &*ciphers {
            *lock(playlist) = Playlist::new(&disc.title_keys(title));
        } else if title == FIRST_PLAY {
            self.unit.store(NOT_KNOWN, Ordering::Relaxed);
        } else if let Some(unit) = unit_of(&disc, title) {
            self.unit.store(unit, Ordering::Relaxed);
        } else {
            log::error(format_args!("the disc has no title {title}"));
        }
    }

    // Decrypts an aligned unit with the key in use, or looks for the one that fits.
    fn decrypt(&self, keys: &[Option<UnitCipher>], unit: &mut [u8]) -> bool {
        let known = match keys {
            [_] => 0,
            _ => self.unit.load(Ordering::Relaxed),
        };
        if known != NOT_KNOWN {
            let key = keys.get(known).and_then(Option::as_ref);
            return key.is_some_and(|key| opens(key, unit));
        }
        self.search(keys, unit)
    }

    // Decrypts an aligned unit with the key that fits, and keeps to that key.
    fn search(&self, keys: &[Option<UnitCipher>], unit: &mut [u8]) -> bool {
        keys.iter().enumerate().any(|(at, key)| {
            let mut copy = unit.to_vec();
            let fits = key.as_ref().is_some_and(|key| opens(key, &mut copy));
            if fits {
                unit.copy_from_slice(&copy);
                // A title that was selected meanwhile stays.
                let order = Ordering::Relaxed;
                let _ = self.unit.compare_exchange(NOT_KNOWN, at, order, order);
            }
            fits
        })
    }
}

fn opens(key: &UnitCipher, unit: &mut [u8]) -> bool {
    key.decrypt(unit);
    let whole = content::ts_sync_count(unit) == ALIGNED_UNIT_LEN / 192;
    if whole {
        content::mark_clear(unit);
    }
    whole
}

// The place of the key of a title; title 0 is the Top Menu.
fn unit_of(disc: &Disc, title: u32) -> Option<usize> {
    let place = match title {
        FIRST_PLAY => 0,
        _ => usize::try_from(title).ok()? + 1,
    };
    let units = &disc.units.as_ref()?.title_cps_unit;
    units.get(place).map(|unit| (*unit).into())
}

#[unsafe(no_mangle)]
pub extern "C" fn aacs_error_str(error: c_int) -> *const c_char {
    let error = usize::try_from(i64::from(error).saturating_neg());
    let text = error.ok().and_then(|n| ERRORS.get(n).copied());
    text.unwrap_or(c"Unknown error code").as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_version(major: *mut c_int, minor: *mut c_int, micro: *mut c_int) {
    for (to, number) in [major, minor, micro].into_iter().zip(VERSION) {
        // SAFETY: null, or a number of the program to fill in.
        if let Some(to) = unsafe { to.as_mut() } {
            *to = number;
        }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn aacs_init() -> *mut Aacs {
    guard(null_mut(), || {
        let disc = Disc::new(std::env::var_os("AACS_NO_CACHE").is_none());
        Box::into_raw(Box::new(Aacs {
            disc: Mutex::new(disc),
            ciphers: RwLock::default(),
            unit: AtomicUsize::new(NOT_KNOWN),
        }))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_set_key_caching(aacs: *mut Aacs, enable: c_int) {
    // SAFETY: null, or an open handle, as for every function here; all its state is behind locks.
    if let Some(aacs) = unsafe { aacs.as_ref() } {
        lock(&aacs.disc).caching = enable != 0;
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_set_fopen(
    aacs: *mut Aacs,
    handle: *mut c_void,
    open: Option<FileOpen2>,
) {
    // SAFETY: as in `aacs_set_key_caching`.
    if let Some(aacs) = unsafe { aacs.as_ref() } {
        let files = open.map_or(Files::Nowhere, |open| Files::Program(handle, open));
        lock(&aacs.disc).files = files;
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn aacs_register_file(open: Option<FileOpen>) -> Option<FileOpen> {
    Some(file::register(open))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_open_device(
    aacs: *mut Aacs,
    path: *const c_char,
    keyfile_path: *const c_char,
) -> c_int {
    guard(UNKNOWN, || {
        // SAFETY: as in `aacs_set_key_caching`.
        let Some(aacs) = (unsafe { aacs.as_ref() }) else {
            return UNKNOWN;
        };
        // SAFETY: the header asks for C strings or NULL.
        let (path, keys) = unsafe { (path_from(path), path_from(keyfile_path)) };
        aacs.open(path, keys)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_open2(
    path: *const c_char,
    keyfile_path: *const c_char,
    error: *mut c_int,
) -> *mut Aacs {
    let aacs = aacs_init();
    // SAFETY: a new handle, and the arguments of this function.
    let result = unsafe { aacs_open_device(aacs, path, keyfile_path) };
    // SAFETY: null, or a number of the program to fill in.
    if let Some(error) = unsafe { error.as_mut() } {
        *error = result;
    }
    aacs
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_open(path: *const c_char, keyfile_path: *const c_char) -> *mut Aacs {
    let mut error = UNKNOWN;
    // SAFETY: the arguments of this function.
    let aacs = unsafe { aacs_open2(path, keyfile_path, &mut error) };
    if error == SUCCESS {
        return aacs;
    }
    // SAFETY: a handle that the program has not seen.
    unsafe { aacs_close(aacs) };
    null_mut()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_close(aacs: *mut Aacs) {
    guard((), || {
        if !aacs.is_null() {
            // SAFETY: `aacs_init` made this pointer from a Box, and a handle is closed once.
            drop(unsafe { Box::from_raw(aacs) });
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_select_title(aacs: *mut Aacs, title: u32) {
    guard((), || {
        // SAFETY: as in `aacs_set_key_caching`.
        if let Some(aacs) = unsafe { aacs.as_ref() } {
            aacs.select(title);
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_decrypt_unit(aacs: *mut Aacs, buf: *mut u8) -> c_int {
    guard(0, || {
        // SAFETY: as in `aacs_set_key_caching`.
        let Some(aacs) = (unsafe { aacs.as_ref() }).filter(|_| !buf.is_null()) else {
            return 0;
        };
        let ciphers = aacs.ciphers.read().unwrap_or_else(PoisonError::into_inner);
        if let Ciphers::HdDvd(playlist) = &*ciphers {
            // SAFETY: not null, and the header asks for a whole pack of an HD DVD.
            let pack = unsafe { std::slice::from_raw_parts_mut(buf, PACK_LEN) };
            return c_int::from(lock(playlist).decrypt(pack));
        }
        // SAFETY: not null, and any unit has its first byte.
        if !content::seed_encrypted(unsafe { std::slice::from_raw_parts(buf, 1) }) {
            return 1;
        }
        match &*ciphers {
            Ciphers::Units(keys, bus) if !keys.is_empty() => {
                // SAFETY: not null, and the header asks for a whole unit of a Blu-ray.
                let unit = unsafe { std::slice::from_raw_parts_mut(buf, ALIGNED_UNIT_LEN) };
                if let Some(bus) = bus {
                    undo_bus(bus, unit);
                }
                c_int::from(aacs.decrypt(keys, unit))
            }
            _ => -1,
        }
    })
}

// Takes off a unit what the drive put on each of its sectors.
fn undo_bus(bus: &BusCipher, unit: &mut [u8]) {
    let sectors = unit.chunks_mut(udf::SECTOR_BYTES);
    sectors.for_each(|sector| bus.decrypt_sector(sector));
}

// 1 also when there is nothing to take off.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_decrypt_bus(aacs: *mut Aacs, buf: *mut u8) -> c_int {
    guard(0, || {
        // SAFETY: as in `aacs_set_key_caching`.
        let Some(aacs) = (unsafe { aacs.as_ref() }).filter(|_| !buf.is_null()) else {
            return 0;
        };
        let ciphers = aacs.ciphers.read().unwrap_or_else(PoisonError::into_inner);
        if let Ciphers::Units(_, Some(bus)) = &*ciphers {
            // SAFETY: not null, and the header asks for a whole unit of a Blu-ray.
            let unit = unsafe { std::slice::from_raw_parts_mut(buf, ALIGNED_UNIT_LEN) };
            if content::seed_encrypted(unit) {
                undo_bus(bus, unit);
            }
        }
        1
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_decrypt_file(aacs: *mut Aacs, buf: *mut u8, size: usize) -> c_int {
    guard(0, || {
        // SAFETY: as in `aacs_set_key_caching`.
        let Some(aacs) = (unsafe { aacs.as_ref() }) else {
            return 0;
        };
        if buf.is_null() || isize::try_from(size).is_err() {
            return 0;
        }
        let ciphers = aacs.ciphers.read().unwrap_or_else(PoisonError::into_inner);
        let Ciphers::HdDvd(playlist) = &*ciphers else {
            return 0;
        };
        // SAFETY: not null, and the program gives `size` bytes that only this call uses.
        let file = unsafe { std::slice::from_raw_parts_mut(buf, size) };
        c_int::from(lock(playlist).decrypt_file(file))
    })
}

/// What `get` finds out about the disc, `none` without a handle.
///
/// # Safety
/// `aacs` is NULL or an open handle.
unsafe fn ask<T: Copy>(aacs: *mut Aacs, none: T, get: impl FnOnce(&mut Disc) -> T) -> T {
    // SAFETY: the caller's word; all the state is behind locks.
    let aacs = unsafe { aacs.as_ref() };
    guard(none, || {
        aacs.map_or(none, |aacs| get(&mut lock(&aacs.disc)))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_mkb_version(aacs: *mut Aacs) -> c_int {
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, 0, |disc| disc.mkb_version().cast_signed()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_disc_id(aacs: *mut Aacs) -> *const u8 {
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), |disc| bytes_or_null(disc.id.as_ref())) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_vid(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        let _ = disc.volume_id();
        bytes_or_null(disc.volume_id.as_ref())
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_pmsn(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        let _ = disc.serial();
        bytes_or_null(disc.serial.as_ref())
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_mk(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        let _ = disc.media_key();
        bytes_or_null(disc.media_key.as_ref())
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_content_cert_id(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| bytes_or_null(disc.cert.as_ref().map(|cert| &cert.id));
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_bdj_root_cert_hash(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        let hash = disc.cert.as_ref().and_then(|c| c.bdj_root_hash.as_ref());
        bytes_or_null(hash)
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs2_get_bdj_root_cert_hash(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        let hash = disc.cert.as_ref().and_then(|c| c.bdj_root_hash_v2.as_ref());
        bytes_or_null(hash)
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_device_binding_id(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        disc.binding_id = store::binding_id();
        disc.binding_id.as_ptr()
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_device_nonce(aacs: *mut Aacs) -> *const u8 {
    let get = |disc: &mut Disc| {
        disc.nonce = store::random();
        disc.nonce.as_ptr()
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null(), get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_bus_encryption(aacs: *mut Aacs) -> u32 {
    let get = |disc: &mut Disc| {
        let asks = disc.cert.as_ref().is_some_and(|cert| cert.bus_encryption);
        let enabled = if asks { BUS_ENCRYPTION_ENABLED } else { 0 };
        let capable = match disc.bus_capable() {
            Some(true) => BUS_ENCRYPTION_CAPABLE,
            _ => 0,
        };
        enabled | capable
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, 0, get) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_basic_cci(aacs: *mut Aacs, title: u32) -> *mut BasicCci {
    let get = |disc: &mut Disc| {
        let cci = basic_cci(disc, title);
        cci.map_or(null_mut(), |cci| give_away(&[cci]))
    };
    // SAFETY: as in `aacs_set_key_caching`.
    unsafe { ask(aacs, null_mut(), get) }
}

// The bits as the file has them (`[BD]` §3.9.4.2).
fn basic_cci(disc: &mut Disc, title: u32) -> Option<BasicCci> {
    // The files are numbered from 1.
    let file = disc.usage_file(unit_of(disc, title)? + 1)?;
    let cci = aacs::cci::basic_cci_data(&file, aacs::mkb::AacsVersion::V10)?;
    let (head, kinds) = cci.split_first_chunk::<4>()?;
    let num_titles = u16::from_be_bytes([head[2], head[3]]);
    let mut title_type: [u8; 128] = kinds.try_into().ok()?;
    for (at, kind) in (0u32..).zip(&mut title_type) {
        // Only the bits of titles that are there.
        let here = u32::from(num_titles).saturating_sub(8 * at).min(8);
        *kind &= !(0xFFu32 >> here) as u8;
    }
    (num_titles <= 1024).then_some(BasicCci {
        epn: (head[0] >> 2) & 1,
        cci: head[0] & 3,
        image_constraint: (head[1] >> 4) & 1,
        digital_only: (head[1] >> 3) & 1,
        apstb: head[1] & 7,
        num_titles,
        title_type,
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_hrl(
    num_entries: *mut c_int,
    mkb_version: *mut c_int,
) -> *mut RlEntry {
    // SAFETY: the arguments of this function.
    unsafe { revoked(Revoked::Hosts, num_entries, mkb_version) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_get_drl(
    num_entries: *mut c_int,
    mkb_version: *mut c_int,
) -> *mut RlEntry {
    // SAFETY: the arguments of this function.
    unsafe { revoked(Revoked::Drives, num_entries, mkb_version) }
}

/// The list for the program, and its two numbers.
///
/// # Safety
/// Each pointer is NULL or a number to fill in.
unsafe fn revoked(who: Revoked, count: *mut c_int, version: *mut c_int) -> *mut RlEntry {
    guard(null_mut(), || {
        let (mkb, ids) = disc::kept_list(who).unwrap_or_default();
        let entries = ids.iter().map(|ids| RlEntry {
            range: ids.range,
            id: ids.first,
        });
        let entries: Vec<_> = entries.collect();
        for (to, number) in [
            (count, entries.len() as c_int),
            (version, mkb.cast_signed()),
        ] {
            // SAFETY: the caller's word.
            if let Some(to) = unsafe { to.as_mut() } {
                *to = number;
            }
        }
        give_away(&entries)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn aacs_free_rl(list: *mut *mut RlEntry) {
    // SAFETY: NULL, or where the program keeps the list.
    if let Some(list) = unsafe { list.as_mut() } {
        // SAFETY: NULL, or from `give_away`; it is not used after this.
        unsafe { libc::free((*list).cast()) };
        *list = null_mut();
    }
}
