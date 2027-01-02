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

use css::{CrackOutcome, TitleData};
use shared::guard;
use source::{IoVec, Source, Stream, StreamCb};
use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::io::{self, Write};

const BLOCK: usize = css::SECTOR_LEN;

const READ_DECRYPT: c_int = 1;
const SEEK_MPEG: c_int = 1;
const SEEK_KEY: c_int = 2;

/// An open disc, `struct dvdcss_s` of the header.
pub struct Dvdcss {
    source: Source,
    // The block the next read starts at, if that is known.
    pos: Option<u32>,
    // The key of the title last asked for; `None` when it has none or none was found.
    key: Option<[u8; 5]>,
    // What was found so far, by the block it was asked for.
    keys: BTreeMap<u32, Option<[u8; 5]>>,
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

// The new handle, null when it cannot be opened.
fn open(source: impl FnOnce(&mut Log) -> io::Result<Source>) -> *mut Dvdcss {
    let env = |name| std::env::var(name).ok();
    let mut log = Log {
        level: level_of(&env("DVDCSS_VERBOSE").unwrap_or_default()),
        error: c"no error",
    };
    let Some(title_only) = title_only(env("DVDCSS_METHOD").as_deref()) else {
        log.error(c"unknown method, use 'title', 'key' or 'disc'");
        return std::ptr::null_mut();
    };
    match source(&mut log) {
        Ok(source) => Box::into_raw(Box::new(Dvdcss {
            source,
            pos: Some(0),
            key: None,
            keys: BTreeMap::new(),
            title_only,
            log,
        })),
        Err(e) => {
            log.debug(&format!("cannot open: {e}"));
            log.error(c"failed to open the disc");
            std::ptr::null_mut()
        }
    }
}

impl Dvdcss {
    fn seek(&mut self, block: c_int) -> c_int {
        let block = u32::try_from(block).ok();
        self.pos = block.filter(|&block| self.source.seek(block));
        self.pos.map_or_else(
            || {
                self.log.error(c"seek error");
                -1
            },
            |block| block as c_int,
        )
    }

    // Makes the key of the title that starts at `block` the current one.
    fn title(&mut self, block: c_int) -> bool {
        self.key = None;
        if self.source.protection() == Some(0) {
            return true;
        }
        let found = u32::try_from(block).ok().and_then(|start| {
            if let Some(known) = self.keys.get(&start) {
                return Some(*known);
            }
            let title = TitleData::From(start);
            let scan = css::crack_key_scan(&mut self.source, title, 16, None, css::MAX_TRIES);
            let key = match scan.outcome {
                CrackOutcome::Cracked(state) => Some(state.title_key),
                CrackOutcome::Unencrypted => None,
                _ => return None,
            };
            self.keys.insert(start, key);
            Some(key)
        });
        match found {
            Some(key) => self.key = key,
            None => self.log.error(c"no CSS key found for this title"),
        }
        found.is_some()
    }

    // Reads `buf`, whole blocks, and returns how many were read.
    fn read(&mut self, buf: &mut [u8], flags: c_int) -> c_int {
        let start = self.pos.take();
        let read = start.map(|start| udf::read_up_to_bad(&mut self.source, start, buf));
        let (Some(start), Some(Ok(got))) = (start, read) else {
            self.log.error(c"read error");
            return -1;
        };
        self.pos = start.checked_add((got / BLOCK) as u32);
        if flags & READ_DECRYPT != 0 {
            for block in buf[..got].as_chunks_mut::<BLOCK>().0 {
                match &self.key {
                    Some(key) => css::descramble_sector(key, block),
                    None if css::is_scrambled_pack(block) => {
                        self.log.error(c"no key but found encrypted block");
                        break;
                    }
                    None => {}
                }
            }
        }
        (got / BLOCK) as c_int
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_open(target: *const c_char) -> *mut Dvdcss {
    guard(std::ptr::null_mut(), || {
        if target.is_null() {
            return std::ptr::null_mut();
        }
        // SAFETY: not null, and the header asks for a C string.
        let given = unsafe { CStr::from_ptr(target) }.to_bytes();
        let device = std::env::var_os("DVDCSS_RAW_DEVICE");
        let device = device.as_ref().map(|device| device.as_encoded_bytes());
        open(|log| Source::open(device.unwrap_or(given), log))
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
        open(|_| Ok(Source::Stream(Stream::new(stream, callbacks))))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dvdcss_close(disc: *mut Dvdcss) -> c_int {
    guard(-1, || {
        if disc.is_null() {
            return -1;
        }
        // SAFETY: `open` made this pointer from a Box, and a handle is closed once.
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
        let (Some(disc), Ok(blocks)) = (unsafe { disc.as_mut() }, usize::try_from(blocks)) else {
            return -1;
        };
        if buffer.is_null() {
            return -1;
        }
        // SAFETY: not null, and the program gives room for `blocks` blocks. Any byte is a valid u8.
        let buf = unsafe { std::slice::from_raw_parts_mut(buffer.cast::<u8>(), blocks * BLOCK) };
        disc.read(buf, flags)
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
        let (Some(disc), Ok(count)) = (unsafe { disc.as_mut() }, usize::try_from(count)) else {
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
        let mut total = 0;
        for v in list.iter().filter(|v| v.len > 0) {
            // SAFETY: the program gives `len` writable bytes at `base`, which is not null.
            let buf = unsafe { std::slice::from_raw_parts_mut(v.base.cast::<u8>(), v.len) };
            let got = disc.read(buf, flags);
            if got < 0 && total == 0 {
                return got;
            }
            total += got.max(0);
            if got < (v.len / BLOCK) as c_int {
                break;
            }
        }
        total
    })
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
