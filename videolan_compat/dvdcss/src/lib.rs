//! The C functions of libdvdcss, for programs that were made for it. The contract of each function
//! is in `include/dvdcss/dvdcss.h`, the differences that remain in the README.

// What a caller must keep to is the C header's text, once for all.
#![allow(clippy::missing_safety_doc)]

mod drive;
#[path = "../../shared.rs"]
mod shared;
#[path = "../../shared_drive.rs"]
mod shared_drive;
mod source;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_drive;

use css::TitleKey;
use shared::guard;
use source::{IoVec, Source, StreamCb};
use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::io::{self, Write};
use udf::SectorRead;

const BLOCK: usize = css::SECTOR_LEN;

const READ_DECRYPT: c_int = 1;
const SEEK_MPEG: c_int = 1;
const SEEK_KEY: c_int = 2;

// The key of a title that is not scrambled.
const NO_KEY: [u8; 5] = [0; 5];

/// An open disc, `struct dvdcss_s` of the header.
pub struct Dvdcss {
    source: Source,
    // The block the next read starts at; -1 when that is not known.
    pos: c_int,
    key: [u8; 5],
    // The keys found so far, by the block they were asked for.
    keys: BTreeMap<c_int, [u8; 5]>,
    // DVDCSS_METHOD=title: a key is looked up only when a program says a title starts.
    title_only: bool,
    log: Log,
}

// What DVDCSS_VERBOSE asks for, and the last error.
struct Log {
    level: i32,
    error: &'static CStr,
}

impl Log {
    fn from_env() -> Self {
        Log {
            level: level_of(&std::env::var("DVDCSS_VERBOSE").unwrap_or_default()),
            error: c"no error",
        }
    }

    fn error(&mut self, what: &'static CStr) {
        self.error = what;
        self.print(1, "error", &what.to_string_lossy());
    }

    fn debug(&self, what: &str) {
        self.print(2, "debug", what);
    }

    fn print(&self, level: i32, kind: &str, what: &str) {
        if self.level >= level {
            // A program may have closed its stderr.
            let _ = writeln!(io::stderr(), "libdvdcss {kind}: {what}");
        }
    }
}

// The number that DVDCSS_VERBOSE starts with.
fn level_of(text: &str) -> i32 {
    let text = text.trim_start();
    let digits = text.find(|c: char| !c.is_ascii_digit());
    text[..digits.unwrap_or(text.len())].parse().unwrap_or(0)
}

// Whether the value of DVDCSS_METHOD is "title"; `None` for one that is no method.
fn title_only(method: Option<&str>) -> Option<bool> {
    match method {
        None | Some("key" | "disc") => Some(false),
        Some(m) => m.starts_with("title").then_some(true),
    }
}

impl Dvdcss {
    fn open(source: impl FnOnce(&Log) -> io::Result<Source>) -> Option<Box<Self>> {
        let mut log = Log::from_env();
        let Some(title_only) = title_only(std::env::var("DVDCSS_METHOD").ok().as_deref()) else {
            log.error(c"unknown method, use 'title', 'key' or 'disc'");
            return None;
        };
        let source = match source(&log) {
            Ok(source) => source,
            Err(e) => {
                log.debug(&format!("cannot open: {e}"));
                log.error(c"failed to open the disc");
                return None;
            }
        };
        let mut disc = Box::new(Dvdcss {
            source,
            pos: -1,
            key: NO_KEY,
            keys: BTreeMap::new(),
            title_only,
            log,
        });
        // A stream that cannot seek is read from where it is.
        if !disc.source.seeks() || disc.seek(0) < 0 {
            disc.pos = 0;
        }
        Some(disc)
    }

    fn seek(&mut self, block: c_int) -> c_int {
        if !self.source.seeks() {
            return -1;
        }
        if self.pos == block && block >= 0 {
            return block;
        }
        if !u32::try_from(block).is_ok_and(|b| self.source.seek(b)) {
            self.log.error(c"seek error");
            self.pos = -1;
            return -1;
        }
        self.pos = block;
        block
    }

    // Reads `buf`, whole blocks. Returns how many blocks were read.
    fn read(&mut self, buf: &mut [u8]) -> c_int {
        let at = u32::try_from(self.pos).ok();
        let Ok(got) = self.source.read(at, buf) else {
            self.log.error(c"read error");
            self.pos = -1;
            return -1;
        };
        let blocks = (got / BLOCK) as c_int;
        if at.is_none() {
            return blocks;
        }
        let next = self.pos.saturating_add(blocks);
        if got < buf.len() {
            // The source may stand inside a block now.
            self.pos = -1;
            if self.seek(next) < 0 {
                return -1;
            }
        }
        self.pos = next;
        blocks
    }

    // Makes the key of the title that starts at `block` the current one.
    fn title(&mut self, block: c_int) -> bool {
        if self.source.protection() == Some(0) {
            self.key = NO_KEY;
            return true;
        }
        if let Some(key) = self.keys.get(&block) {
            self.key = *key;
            return true;
        }
        let found = match u32::try_from(block) {
            Ok(start) => css::title_key_at(&mut Blocks(self), start),
            Err(_) => TitleKey::Unknown,
        };
        self.key = match found {
            TitleKey::Found(key) => key,
            TitleKey::Clear => NO_KEY,
            TitleKey::Unknown => {
                self.log.error(c"no CSS key found for this title");
                return false;
            }
        };
        self.log
            .debug(&format!("title at block {block}: {found:?}"));
        self.keys.insert(block, self.key);
        true
    }

    // Descrambles one block with the current key.
    fn open_block(&self, block: &mut [u8]) {
        css::descramble_sector(&self.key, block);
        // Programs rely on it in every block of a scrambled title.
        block[0x14] &= 0x8f;
    }
}

// The disc for the key search.
struct Blocks<'a>(&'a mut Dvdcss);

impl SectorRead for Blocks<'_> {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        let at = c_int::try_from(lba).map_err(io::Error::other)?;
        if self.0.seek(at) < 0 {
            return Err(io::Error::other("seek"));
        }
        match usize::try_from(self.0.read(buf)) {
            Ok(blocks) => Ok(blocks * BLOCK),
            Err(_) => Err(io::Error::other("read")),
        }
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }
}

fn handed_over(disc: Option<Box<Dvdcss>>) -> *mut Dvdcss {
    disc.map_or(std::ptr::null_mut(), Box::into_raw)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_open(target: *const c_char) -> *mut Dvdcss {
    guard(std::ptr::null_mut(), || {
        if target.is_null() {
            return std::ptr::null_mut();
        }
        // SAFETY: not null, and the header asks for a C string.
        let given = unsafe { CStr::from_ptr(target) }.to_bytes().to_vec();
        handed_over(Dvdcss::open(|log| {
            match std::env::var_os("DVDCSS_RAW_DEVICE") {
                Some(device) => Source::open(device.as_encoded_bytes(), log),
                None => Source::open(&given, log),
            }
        }))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_open_stream(
    stream: *mut c_void,
    callbacks: *mut StreamCb,
) -> *mut Dvdcss {
    guard(std::ptr::null_mut(), || {
        if stream.is_null() || callbacks.is_null() {
            return std::ptr::null_mut();
        }
        // SAFETY: not null, and the header asks for a filled structure.
        let callbacks = unsafe { callbacks.read() };
        handed_over(Dvdcss::open(|_| Ok(Source::Stream(stream, callbacks))))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_close(disc: *mut Dvdcss) -> c_int {
    guard(-1, || {
        if disc.is_null() {
            return -1;
        }
        // SAFETY: `handed_over` made this pointer from a Box, and a handle is closed once.
        drop(unsafe { Box::from_raw(disc) });
        0
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_seek(disc: *mut Dvdcss, block: c_int, flags: c_int) -> c_int {
    guard(-1, || {
        // SAFETY: null, or an open handle that no other thread uses, as the header's library asks.
        let Some(disc) = (unsafe { disc.as_mut() }) else {
            return -1;
        };
        let look = flags & SEEK_KEY != 0 || (flags & SEEK_MPEG != 0 && !disc.title_only);
        if look && !disc.title(block) {
            return -1;
        }
        disc.seek(block)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_read(
    disc: *mut Dvdcss,
    buffer: *mut c_void,
    blocks: c_int,
    flags: c_int,
) -> c_int {
    guard(-1, || {
        // SAFETY: as in `dvdcss_seek`.
        let Some(disc) = (unsafe { disc.as_mut() }) else {
            return -1;
        };
        let Ok(blocks) = usize::try_from(blocks) else {
            return -1;
        };
        if buffer.is_null() {
            return -1;
        }
        // SAFETY: not null, and the program gives room for `blocks` blocks. Any byte is a valid u8.
        let buf = unsafe { std::slice::from_raw_parts_mut(buffer.cast::<u8>(), blocks * BLOCK) };
        let got = disc.read(buf);
        if got <= 0 || flags & READ_DECRYPT == 0 {
            return got;
        }
        let mut read = buf.as_chunks_mut::<BLOCK>().0.iter_mut().take(got as usize);
        if disc.key != NO_KEY {
            read.for_each(|block| disc.open_block(block));
        } else if read.any(|block| block[0x14] & 0x30 != 0) {
            disc.log.error(c"no key but found encrypted block");
        }
        got
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_readv(
    disc: *mut Dvdcss,
    buffers: *mut c_void,
    count: c_int,
    flags: c_int,
) -> c_int {
    guard(-1, || {
        // SAFETY: as in `dvdcss_seek`.
        let Some(disc) = (unsafe { disc.as_mut() }) else {
            return -1;
        };
        let Ok(count) = usize::try_from(count) else {
            return -1;
        };
        if buffers.is_null() {
            return -1;
        }
        // SAFETY: not null, and the program gives an array of `count` entries.
        let list = unsafe { std::slice::from_raw_parts(buffers.cast::<IoVec>(), count) };
        let wrong = |v: &IoVec| !v.len.is_multiple_of(BLOCK) || (v.base.is_null() && v.len > 0);
        if list.iter().any(wrong) {
            return -1;
        }
        let got = match disc.source {
            Source::Stream(handle, cb) => {
                let Some(readv) = cb.readv else { return -1 };
                // SAFETY: the program gave this function and this handle to be called together; the
                // list is the one it passed.
                let got = unsafe { readv(handle, buffers, count as c_int) };
                disc.pos = match got {
                    ..0 => -1,
                    _ => disc.pos.saturating_add(got / BLOCK as c_int),
                };
                if got < 0 { got } else { got / BLOCK as c_int }
            }
            _ => read_each(disc, list),
        };
        if got <= 0 || flags & READ_DECRYPT == 0 {
            return got;
        }
        // SAFETY: each entry names `len` writable bytes that nothing else uses during the call.
        let filled = list.iter().filter(|v| v.len > 0).flat_map(|v| {
            let buf = unsafe { std::slice::from_raw_parts_mut(v.base.cast::<u8>(), v.len) };
            buf.as_chunks_mut::<BLOCK>().0.iter_mut()
        });
        if disc.key != NO_KEY {
            filled
                .take(got as usize)
                .for_each(|block| disc.open_block(block));
        }
        got
    })
}

// Fills the buffers of `list` one after the other, up to the first that is not filled.
fn read_each(disc: &mut Dvdcss, list: &[IoVec]) -> c_int {
    let mut total: c_int = 0;
    for v in list.iter().filter(|v| v.len > 0) {
        // SAFETY: the program gives `len` writable bytes at `base`, checked not to be null.
        let buf = unsafe { std::slice::from_raw_parts_mut(v.base.cast::<u8>(), v.len) };
        match disc.read(buf) {
            got if got < 0 && total == 0 => return got,
            ..0 => break,
            got => {
                total = total.saturating_add(got);
                if (got as usize) < v.len / BLOCK {
                    break;
                }
            }
        }
    }
    total
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_error(disc: *const Dvdcss) -> *const c_char {
    // SAFETY: as in `dvdcss_seek`.
    let disc = unsafe { disc.as_ref() };
    disc.map_or(c"no disc", |d| d.log.error).as_ptr()
}

// Only a drive can tell: an image counts as scrambled, as it does for libdvdcss.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_is_scrambled(disc: *mut Dvdcss) -> c_int {
    // SAFETY: as in `dvdcss_seek`.
    let disc = unsafe { disc.as_ref() };
    c_int::from(disc.is_some_and(|disc| disc.source.protection() != Some(0)))
}

// 1 is CSS, and CPPM on a DVD-Audio; 2 is CPRM.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_get_encryption_type(disc: *mut Dvdcss) -> c_int {
    // SAFETY: as in `dvdcss_seek`.
    let disc = unsafe { disc.as_ref() };
    let kind = disc.and_then(|disc| disc.source.protection());
    kind.unwrap_or(0).into()
}
