//! The C functions of libudfread, for programs that were made for it. The contract of each function
//! is in `include/udfread/`, the differences that remain in the README.

// What a caller must keep to is the C header's text, once for all.
#![allow(clippy::missing_safety_doc)]

mod disc;
mod log;
#[path = "../../shared.rs"]
mod shared;
#[cfg(test)]
mod tests;

use disc::{BlockInput, Disc, Input, Kind};
use log::{Log, Logger};
use shared::{guard, path_of};
use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
use std::ptr::null_mut;
use std::sync::Arc;
use udf::{FileMap, FileSectorSource, Partition};

const BLOCK: usize = udf::SECTOR_BYTES;
const VERSION: [c_int; 3] = [1, 3, 0];

const PARTITION_FIRST: c_int = -1;
const PARTITION_LAST: c_int = -2;

const DT_DIR: c_uint = 1;
const DT_REG: c_uint = 2;

const SEEK_SET: c_int = 0;
const SEEK_CUR: c_int = 1;
const SEEK_END: c_int = 2;

/// An image, `udfread` of the header.
pub struct Udfread {
    partition: Partition,
    log: Arc<Log>,
    disc: Option<Arc<Disc>>,
}

/// A list of a folder, `UDFDIR`.
pub struct UdfDir {
    disc: Arc<Disc>,
    folder: usize,
    next: usize,
}

/// A file, `UDFFILE`.
pub struct UdfFile {
    disc: Arc<Disc>,
    map: FileMap,
    pos: u64,
    // The block of the file that `block` holds.
    held: Option<u64>,
    block: [u8; BLOCK],
}

/// `struct udfread_dirent`.
#[repr(C)]
pub struct Dirent {
    pub kind: c_uint,
    pub name: *const c_char,
}

fn banner() -> String {
    let [major, minor, micro] = VERSION;
    format!("libudfread {major}.{minor}.{micro} (freemkv)\n")
}

/// The bytes of a C string, `None` for NULL and for an empty one.
///
/// # Safety
/// `text` is NULL or a C string that lives as long as the result is used.
unsafe fn text_of<'a>(text: *const c_char) -> Option<&'a [u8]> {
    if text.is_null() {
        return None;
    }
    // SAFETY: the caller's word, and not null.
    let text = unsafe { CStr::from_ptr(text) }.to_bytes();
    (!text.is_empty()).then_some(text)
}

// A handle for the program, NULL for none.
fn handed_over<T>(made: Option<T>) -> *mut T {
    made.map_or(null_mut(), |made| Box::into_raw(Box::new(made)))
}

/// Takes back what `handed_over` gave.
///
/// # Safety
/// `made` is NULL or comes from `handed_over`, and is not used any more.
unsafe fn take_back<T>(made: *mut T) -> Option<Box<T>> {
    // SAFETY: the caller's word, and not null.
    (!made.is_null()).then(|| unsafe { Box::from_raw(made) })
}

impl Udfread {
    fn open(&mut self, input: Input) -> c_int {
        match Disc::open(input, self.partition, &self.log) {
            Ok(disc) => {
                let name = &disc.volume_id;
                self.log.info(format_args!("Volume Identifier: {name:?}"));
                self.disc = Some(Arc::new(disc));
                0
            }
            Err(e) => {
                self.log
                    .error(format_args!("cannot read the file system: {e}"));
                -1
            }
        }
    }
}

impl UdfDir {
    fn open(disc: &Arc<Disc>, kind: &Kind) -> Option<Self> {
        match *kind {
            Kind::Folder(folder) if !disc.folders[folder].broken => Some(UdfDir {
                disc: Arc::clone(disc),
                folder,
                next: 0,
            }),
            _ => None,
        }
    }
}

impl UdfFile {
    fn open(disc: &Arc<Disc>, kind: &Kind) -> Option<Self> {
        let Kind::File(file) = kind else {
            disc.log
                .info(format_args!("cannot open a folder as a file"));
            return None;
        };
        Some(UdfFile {
            map: disc.map(file)?,
            disc: Arc::clone(disc),
            pos: 0,
            held: None,
            block: [0; BLOCK],
        })
    }

    // Reads on from `pos`. Returns what was read before an error, `None` when that is nothing.
    fn read(&mut self, buf: &mut [u8]) -> Option<usize> {
        let left = self.map.size().saturating_sub(self.pos);
        let want = usize::try_from(left).unwrap_or(usize::MAX).min(buf.len());
        let buf = &mut buf[..want];
        if let Some(bytes) = self.map.inline() {
            let held = usize::try_from(self.pos)
                .ok()
                .and_then(|at| bytes.get(at..));
            let held = held.unwrap_or_default();
            let n = held.len().min(want);
            buf[..n].copy_from_slice(&held[..n]);
            buf[n..].fill(0);
            self.pos += want as u64;
            return Some(want);
        }
        let mut done = 0;
        while done < want {
            match self.read_some(&mut buf[done..]) {
                0 if done == 0 => return None,
                0 => break,
                n => {
                    done += n;
                    self.pos += n as u64;
                }
            }
        }
        Some(done)
    }

    // Reads whole blocks, or a part of one. 0 when that fails; `buf` is not empty.
    fn read_some(&mut self, buf: &mut [u8]) -> usize {
        let block = self.pos / BLOCK as u64;
        let at = (self.pos % BLOCK as u64) as usize;
        if at == 0 && buf.len() >= BLOCK {
            return self.disc.read(&self.map, block, buf, 0) * BLOCK;
        }
        if self.held != Some(block) {
            self.held = None;
            if self.disc.read(&self.map, block, &mut self.block, 0) != 1 {
                return 0;
            }
            self.held = Some(block);
        }
        let n = buf.len().min(BLOCK - at);
        buf[..n].copy_from_slice(&self.block[at..at + n]);
        n
    }

    fn seek(&mut self, by: i64, whence: c_int) -> i64 {
        let from = match whence {
            SEEK_SET => 0,
            SEEK_CUR => signed(self.pos),
            SEEK_END => signed(self.map.size()),
            _ => return -1,
        };
        match from.checked_add(by) {
            Some(to @ 0..) => {
                self.pos = to.cast_unsigned();
                to
            }
            _ => -1,
        }
    }
}

// A size a C program can take; the disc may state any.
fn signed(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

#[unsafe(no_mangle)]
pub extern "C" fn udfread_init() -> *mut Udfread {
    guard(null_mut(), || {
        let log = Log::from_env();
        log.info(format_args!("{}", banner().trim_end()));
        handed_over(Some(Udfread {
            partition: Partition::Named,
            log: Arc::new(log),
            disc: None,
        }))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_select_partition(udf: *mut Udfread, partition: c_int) -> c_int {
    guard(-1, || {
        // SAFETY: null, or a handle of `udfread_init` that no other thread uses before the open.
        let Some(udf) = (unsafe { udf.as_mut() }).filter(|u| u.disc.is_none()) else {
            return -1;
        };
        udf.partition = match partition {
            // A disc has one. Of two, the one its files are in.
            PARTITION_FIRST => Partition::Named,
            PARTITION_LAST => Partition::Last,
            ..PARTITION_LAST => return -1,
            // No number is past 16 bits: this one is on no disc.
            _ => Partition::Number(u16::try_from(partition).unwrap_or(u16::MAX)),
        };
        0
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_set_log(
    udf: *mut Udfread,
    ctx: *mut c_void,
    logger: Option<Logger>,
) -> c_int {
    guard(-1, || {
        // SAFETY: as in `udfread_select_partition`.
        let Some(udf) = (unsafe { udf.as_ref() }).filter(|u| u.disc.is_none()) else {
            return -1;
        };
        udf.log.send_to(logger, ctx);
        if logger.is_some() {
            udf.log.write(&banner());
        }
        0
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_set_log_level(udf: *mut Udfread, level: c_int) -> c_int {
    guard(-1, || {
        // SAFETY: null, or a handle of `udfread_init`. Nothing is changed through it but an atomic.
        let Some(udf) = (unsafe { udf.as_ref() }) else {
            return -1;
        };
        if !(log::NONE..=log::TRACE).contains(&level) {
            return -1;
        }
        udf.log.set_level(level);
        0
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_open_input(udf: *mut Udfread, input: *mut BlockInput) -> c_int {
    guard(-1, || {
        // SAFETY: as in `udfread_select_partition`.
        let Some(udf) = (unsafe { udf.as_mut() }).filter(|u| u.disc.is_none()) else {
            return -1;
        };
        // SAFETY: null, or the program's filled structure.
        if (unsafe { input.as_ref() }).is_none_or(|i| i.read.is_none()) {
            return -1;
        }
        udf.open(Input::program(input))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_open(udf: *mut Udfread, path: *const c_char) -> c_int {
    guard(-1, || {
        // SAFETY: as in `udfread_select_partition`.
        let Some(udf) = (unsafe { udf.as_mut() }).filter(|u| u.disc.is_none()) else {
            return -1;
        };
        // SAFETY: the header asks for a C string or NULL.
        let Some(path) = (unsafe { text_of(path) }) else {
            return -1;
        };
        let file = path_of(&device_name(path)).ok();
        let Some(file) = file.and_then(|path| FileSectorSource::open(&path).ok()) else {
            udf.log.error(format_args!("cannot open the image"));
            return -1;
        };
        udf.open(Input::File(file))
    })
}

// `D:` is a drive, which Windows opens as a file under another name.
fn device_name(path: &[u8]) -> Vec<u8> {
    match path {
        [letter, b':'] | [letter, b':', b'\\'] if cfg!(windows) => {
            [&br"\\.\"[..], &[*letter, b':']].concat()
        }
        _ => path.to_vec(),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_close(udf: *mut Udfread) {
    guard((), || {
        // SAFETY: NULL, or a handle of `udfread_init` that is closed once.
        let udf = unsafe { take_back(udf) };
        if let Some(disc) = udf.and_then(|udf| udf.disc) {
            // A file still open finds no input any more.
            disc.close();
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_get_volume_id(udf: *mut Udfread) -> *const c_char {
    // SAFETY: null, or a handle of `udfread_init`.
    let disc = unsafe { udf.as_ref() }.and_then(|u| u.disc.as_ref());
    disc.map_or(std::ptr::null(), |disc| disc.volume_id.as_ptr())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_get_volume_set_id(
    udf: *mut Udfread,
    buffer: *mut c_void,
    size: usize,
) -> usize {
    // SAFETY: null, or a handle of `udfread_init`.
    let Some(udf) = (unsafe { udf.as_ref() }) else {
        return 0;
    };
    if buffer.is_null() {
        return 0;
    }
    let none = [0; 128];
    let id = udf.disc.as_ref().map_or(&none, |d| d.volume_set_id());
    // SAFETY: the buffer has room for `size` bytes, and `id` holds 128.
    unsafe {
        buffer
            .cast::<u8>()
            .copy_from(id.as_ptr(), size.min(id.len()))
    };
    id.len()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_opendir(udf: *mut Udfread, path: *const c_char) -> *mut UdfDir {
    guard(null_mut(), || {
        // SAFETY: a handle of `udfread_init` and a C string, or null.
        let (udf, path) = unsafe { (udf.as_ref(), text_of(path)) };
        let disc = udf.and_then(|u| u.disc.as_ref());
        handed_over(disc.and_then(|disc| UdfDir::open(disc, disc.find(path?)?)))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_opendir_at(dir: *mut UdfDir, name: *const c_char) -> *mut UdfDir {
    guard(null_mut(), || {
        // SAFETY: a handle of `udfread_opendir` and a C string, or null.
        let (dir, name) = unsafe { (dir.as_ref(), text_of(name)) };
        handed_over(dir.and_then(|d| UdfDir::open(&d.disc, d.disc.find_in(d.folder, name?)?)))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_readdir(dir: *mut UdfDir, entry: *mut Dirent) -> *mut Dirent {
    guard(null_mut(), || {
        // SAFETY: null, or a handle of `udfread_opendir` that no other thread uses.
        let Some(dir) = (unsafe { dir.as_mut() }).filter(|_| !entry.is_null()) else {
            return null_mut();
        };
        let Some(item) = dir.disc.folders[dir.folder].items.get(dir.next) else {
            return null_mut();
        };
        dir.next += 1;
        let kind = match item.kind {
            Kind::Folder(_) => DT_DIR,
            Kind::File(_) => DT_REG,
        };
        let name = item.name.as_ptr();
        // SAFETY: not null, and the program's structure to fill in.
        unsafe { entry.write(Dirent { kind, name }) };
        entry
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_rewinddir(dir: *mut UdfDir) {
    // SAFETY: as in `udfread_readdir`.
    if let Some(dir) = unsafe { dir.as_mut() } {
        dir.next = 0;
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_closedir(dir: *mut UdfDir) {
    // SAFETY: NULL, or a handle of `udfread_opendir` that is closed once.
    guard((), || drop(unsafe { take_back(dir) }))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_open(udf: *mut Udfread, path: *const c_char) -> *mut UdfFile {
    guard(null_mut(), || {
        // SAFETY: a handle of `udfread_init` and a C string, or null.
        let (udf, path) = unsafe { (udf.as_ref(), text_of(path)) };
        let disc = udf.and_then(|u| u.disc.as_ref());
        handed_over(disc.and_then(|disc| UdfFile::open(disc, disc.find(path?)?)))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_openat(
    dir: *mut UdfDir,
    name: *const c_char,
) -> *mut UdfFile {
    guard(null_mut(), || {
        // SAFETY: a handle of `udfread_opendir` and a C string, or null.
        let (dir, name) = unsafe { (dir.as_ref(), text_of(name)) };
        handed_over(dir.and_then(|d| UdfFile::open(&d.disc, d.disc.find_in(d.folder, name?)?)))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_close(file: *mut UdfFile) {
    // SAFETY: NULL, or a handle of `udfread_file_open` that is closed once.
    guard((), || drop(unsafe { take_back(file) }))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_size(file: *mut UdfFile) -> i64 {
    // SAFETY: null, or a handle of `udfread_file_open`.
    unsafe { file.as_ref() }.map_or(-1, |file| signed(file.map.size()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_lba(file: *mut UdfFile, block: u32) -> u32 {
    // SAFETY: null, or a handle of `udfread_file_open`.
    let lba = unsafe { file.as_ref() }.and_then(|file| file.map.lba(block.into()));
    lba.unwrap_or(0)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_read_blocks(
    file: *mut UdfFile,
    buf: *mut c_void,
    block: u32,
    blocks: u32,
    flags: c_int,
) -> u32 {
    guard(0, || {
        // SAFETY: null, or a handle of `udfread_file_open`.
        let Some(file) = (unsafe { file.as_ref() }) else {
            return 0;
        };
        let bytes = usize::try_from(blocks)
            .ok()
            .and_then(|n| n.checked_mul(BLOCK));
        let Some(bytes) = bytes.filter(|&n| n > 0 && !buf.is_null()) else {
            return 0;
        };
        // SAFETY: not null, and the program gives room for `blocks` blocks. Any byte is a valid u8.
        let buf = unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), bytes) };
        file.disc.read(&file.map, block.into(), buf, flags) as u32
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_read(
    file: *mut UdfFile,
    buf: *mut c_void,
    bytes: usize,
) -> isize {
    guard(-1, || {
        // SAFETY: null, or a handle of `udfread_file_open` that no other thread uses.
        let Some(file) = (unsafe { file.as_mut() }) else {
            return -1;
        };
        if buf.is_null() || isize::try_from(bytes).is_err() {
            return -1;
        }
        // SAFETY: not null, and the program gives room for `bytes` bytes. Any byte is a valid u8.
        let buf = unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), bytes) };
        file.read(buf).map_or(-1, |n| n as isize)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_tell(file: *mut UdfFile) -> i64 {
    // SAFETY: null, or a handle of `udfread_file_open`.
    unsafe { file.as_ref() }.map_or(-1, |file| signed(file.pos))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_seek(file: *mut UdfFile, pos: i64, whence: c_int) -> i64 {
    // SAFETY: null, or a handle of `udfread_file_open` that no other thread uses.
    unsafe { file.as_mut() }.map_or(-1, |file| file.seek(pos, whence))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_get_version(
    major: *mut c_int,
    minor: *mut c_int,
    micro: *mut c_int,
) {
    for (to, number) in [major, minor, micro].into_iter().zip(VERSION) {
        // SAFETY: null, or a number of the program to fill in.
        if let Some(to) = unsafe { to.as_mut() } {
            *to = number;
        }
    }
}
