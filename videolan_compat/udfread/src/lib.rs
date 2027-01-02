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

use disc::{BlockInput, Blocks, Disc, Folder, Input, named};
use log::{Log, Logger};
use shared::{guard, path_of};
use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
use std::io::{Read, Seek, SeekFrom};
use std::ptr::{null, null_mut};
use std::sync::Arc;
use udf::{DirEntry, FileSectorSource, Partition};

const BLOCK: usize = udf::SECTOR_BYTES;
const VERSION: [c_int; 3] = [1, 3, 0];
// The bytes of a Volume Set Identifier.
const SET_ID: usize = 128;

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
    folder: Arc<Folder>,
    next: usize,
}

/// A file, `UDFFILE`.
pub struct UdfFile {
    disc: Arc<Disc>,
    file: udf::File<Blocks>,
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

// The answer 0, or -1 for `None`.
fn code(body: impl FnOnce() -> Option<()>) -> c_int {
    guard(-1, || body().map_or(-1, |()| 0))
}

// A handle for the program, NULL for `None`.
fn handle<T>(body: impl FnOnce() -> Option<T>) -> *mut T {
    guard(null_mut(), || {
        body().map_or(null_mut(), |made| Box::into_raw(Box::new(made)))
    })
}

/// Takes back what `handle` gave.
///
/// # Safety
/// `made` is NULL or comes from `handle`, and is not used any more.
unsafe fn take_back<T>(made: *mut T) -> Option<Box<T>> {
    // SAFETY: the caller's word, and not null.
    (!made.is_null()).then(|| unsafe { Box::from_raw(made) })
}

/// The bytes of a C string, `None` for NULL and for an empty one.
///
/// # Safety
/// `text` is NULL or a C string that lives as long as the result is used.
unsafe fn text_of<'a>(text: *const c_char) -> Option<&'a [u8]> {
    // SAFETY: the caller's word, and not null.
    let text = (!text.is_null()).then(|| unsafe { CStr::from_ptr(text) }.to_bytes());
    text.filter(|text| !text.is_empty())
}

/// A handle whose image is not open yet.
///
/// # Safety
/// `udf` is NULL or a handle of `udfread_init`, which no other thread uses before the open.
unsafe fn unopened<'a>(udf: *mut Udfread) -> Option<&'a mut Udfread> {
    // SAFETY: the caller's word.
    unsafe { udf.as_mut() }.filter(|udf| udf.disc.is_none())
}

/// The open image of a handle.
///
/// # Safety
/// `udf` is NULL or a handle of `udfread_init`.
unsafe fn opened<'a>(udf: *mut Udfread) -> Option<&'a Arc<Disc>> {
    // SAFETY: the caller's word.
    unsafe { udf.as_ref() }?.disc.as_ref()
}

/// The program's buffer, `None` for NULL and for a size that no buffer has.
///
/// # Safety
/// `buf` is NULL or has room for `bytes` bytes.
unsafe fn room<'a>(buf: *mut c_void, bytes: Option<usize>) -> Option<&'a mut [u8]> {
    let bytes = bytes.filter(|&n| isize::try_from(n).is_ok() && !buf.is_null())?;
    // SAFETY: the caller's word, and not null. Any byte is a valid u8.
    Some(unsafe { std::slice::from_raw_parts_mut(buf.cast(), bytes) })
}

impl Udfread {
    fn open(&mut self, input: Input) -> Option<()> {
        let disc = Disc::open(input, self.partition, &self.log);
        let disc = self.log.ok("read the file system", disc)?;
        let name = &disc.volume_id;
        self.log
            .print(log::INFO, format_args!("Volume Identifier: {name:?}"));
        self.disc = Some(Arc::new(disc));
        Some(())
    }
}

impl UdfDir {
    fn open(disc: &Arc<Disc>, dir: &DirEntry) -> Option<Self> {
        Some(UdfDir {
            folder: disc.folder(dir)?,
            disc: Arc::clone(disc),
            next: 0,
        })
    }
}

impl UdfFile {
    fn open(disc: &Arc<Disc>, file: &DirEntry) -> Option<Self> {
        Some(UdfFile {
            file: udf::File::new(Blocks(Arc::clone(disc), 0), disc.map(file)?),
            disc: Arc::clone(disc),
        })
    }

    // Reads on, up to what does not read. -1 when that comes first.
    fn read(&mut self, buf: &mut [u8]) -> isize {
        let mut done = 0;
        while let Some(left) = buf.get_mut(done..).filter(|left| !left.is_empty()) {
            match self.disc.log.ok("read a file", self.file.read(left)) {
                Some(0) => break,
                Some(n) => done += n,
                None if done == 0 => return -1,
                None => break,
            }
        }
        done as isize
    }

    // Reads whole blocks from `first` on, and returns how many.
    fn read_blocks(&self, first: u32, buf: &mut [u8], flags: c_int) -> u32 {
        let log = &self.disc.log;
        let wanted = buf.len() / BLOCK;
        log.print(log::TRACE, format_args!("{wanted} blocks from {first}"));
        let mut blocks = Blocks(Arc::clone(&self.disc), flags);
        let read = (self.file.map()).read_sectors(&mut blocks, first.into(), buf);
        let read = log.ok("read the blocks of a file", read).unwrap_or(0) / BLOCK;
        if read < wanted {
            let bad = first as usize + read;
            log.print(log::ERROR, format_args!("no block {bad} of a file"));
        }
        read as u32
    }

    fn tell(&mut self) -> i64 {
        self.file.stream_position().map_or(-1, signed)
    }

    fn seek(&mut self, by: i64, whence: c_int) -> Option<i64> {
        let from = match whence {
            SEEK_SET => 0,
            SEEK_CUR => self.tell(),
            SEEK_END => signed(self.file.map().size()),
            _ => return None,
        };
        let to = from.checked_add(by)?;
        let at = SeekFrom::Start(u64::try_from(to).ok()?);
        self.file.seek(at).ok().map(signed)
    }
}

// A size a C program can take; the disc may state any.
fn signed(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

#[unsafe(no_mangle)]
pub extern "C" fn udfread_init() -> *mut Udfread {
    handle(|| {
        let log = Log::from_env();
        log.print(log::INFO, format_args!("{}", banner().trim_end()));
        Some(Udfread {
            partition: Partition::Named,
            log: Arc::new(log),
            disc: None,
        })
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_select_partition(udf: *mut Udfread, partition: c_int) -> c_int {
    code(|| {
        // SAFETY: a handle of `udfread_init` or null, as the header asks.
        let udf = unsafe { unopened(udf) }?;
        udf.partition = match partition {
            // A disc has one. Of two, the one its files are in.
            PARTITION_FIRST => Partition::Named,
            PARTITION_LAST => Partition::Last,
            ..PARTITION_LAST => return None,
            // No number is past 16 bits: this one is on no disc.
            _ => Partition::Number(u16::try_from(partition).unwrap_or(u16::MAX)),
        };
        Some(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_set_log(
    udf: *mut Udfread,
    ctx: *mut c_void,
    logger: Option<Logger>,
) -> c_int {
    code(|| {
        // SAFETY: as in `udfread_select_partition`.
        let log = &unsafe { unopened(udf) }?.log;
        log.send_to(logger, ctx);
        logger.is_some().then(|| log.write(&banner()));
        Some(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_set_log_level(udf: *mut Udfread, level: c_int) -> c_int {
    // SAFETY: null, or a handle of `udfread_init`. Nothing is changed through it but an atomic.
    code(|| unsafe { udf.as_ref() }?.log.set_level(level))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_open_input(udf: *mut Udfread, input: *mut BlockInput) -> c_int {
    code(|| {
        // SAFETY: as in `udfread_select_partition`, and the program's filled structure or null.
        let (udf, filled) = unsafe { (unopened(udf)?, input.as_ref()?) };
        filled.read?;
        udf.open(Input::Program(input))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_open(udf: *mut Udfread, path: *const c_char) -> c_int {
    code(|| {
        // SAFETY: as in `udfread_select_partition`, and a C string or null.
        let (udf, path) = unsafe { (unopened(udf)?, text_of(path)?) };
        let path = udf.log.ok("use the path", path_of(&device_name(path)))?;
        let image = udf
            .log
            .ok("open the image", FileSectorSource::open(&path))?;
        udf.open(Input::File(image))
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
        if let Some(disc) = unsafe { take_back(udf) }.and_then(|udf| udf.disc) {
            disc.close();
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_get_volume_id(udf: *mut Udfread) -> *const c_char {
    // SAFETY: null, or a handle of `udfread_init`.
    unsafe { opened(udf) }.map_or(null(), |disc| disc.volume_id.as_ptr())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_get_volume_set_id(
    udf: *mut Udfread,
    buffer: *mut c_void,
    size: usize,
) -> usize {
    guard(0, || {
        // SAFETY: null, or a handle of `udfread_init`; null, or room for `size` bytes.
        let (udf, buffer) = unsafe { (udf.as_ref(), room(buffer, Some(size.min(SET_ID)))) };
        let (Some(udf), Some(buffer)) = (udf, buffer) else {
            return 0;
        };
        let disc = udf.disc.as_ref();
        let id = disc.map_or(&[0; SET_ID], |disc| disc.fs.volume_set_id());
        buffer.copy_from_slice(&id[..buffer.len()]);
        SET_ID
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_opendir(udf: *mut Udfread, path: *const c_char) -> *mut UdfDir {
    handle(|| {
        // SAFETY: a handle of `udfread_init` and a C string, or null.
        let (disc, path) = unsafe { (opened(udf)?, text_of(path)?) };
        UdfDir::open(disc, &disc.find(path)?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_opendir_at(dir: *mut UdfDir, name: *const c_char) -> *mut UdfDir {
    handle(|| {
        // SAFETY: a handle of `udfread_opendir` and a C string, or null.
        let (dir, name) = unsafe { (dir.as_ref()?, text_of(name)?) };
        UdfDir::open(&dir.disc, &named(&dir.folder, name)?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_readdir(dir: *mut UdfDir, entry: *mut Dirent) -> *mut Dirent {
    let next = || {
        // SAFETY: null, or a handle of `udfread_opendir` that no other thread uses.
        let dir = unsafe { dir.as_mut() }.filter(|_| !entry.is_null())?;
        let (name, item) = dir.folder.get(dir.next)?;
        dir.next += 1;
        let kind = if item.is_dir { DT_DIR } else { DT_REG };
        let name = name.as_ptr();
        // SAFETY: not null, and the program's structure to fill in.
        unsafe { entry.write(Dirent { kind, name }) };
        Some(entry)
    };
    guard(null_mut(), || next().unwrap_or(null_mut()))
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
    handle(|| {
        // SAFETY: a handle of `udfread_init` and a C string, or null.
        let (disc, path) = unsafe { (opened(udf)?, text_of(path)?) };
        UdfFile::open(disc, &disc.find(path)?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_openat(
    dir: *mut UdfDir,
    name: *const c_char,
) -> *mut UdfFile {
    handle(|| {
        // SAFETY: a handle of `udfread_opendir` and a C string, or null.
        let (dir, name) = unsafe { (dir.as_ref()?, text_of(name)?) };
        UdfFile::open(&dir.disc, &named(&dir.folder, name)?)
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
    unsafe { file.as_ref() }.map_or(-1, |file| signed(file.file.map().size()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_lba(file: *mut UdfFile, block: u32) -> u32 {
    // SAFETY: null, or a handle of `udfread_file_open`.
    let lba = unsafe { file.as_ref() }.and_then(|file| file.file.map().lba(block.into()));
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
        let bytes = (blocks as usize).checked_mul(BLOCK);
        // SAFETY: null, or a handle of `udfread_file_open`; null, or room for `blocks` blocks.
        let (file, buf) = unsafe { (file.as_ref(), room(buf, bytes)) };
        (file.zip(buf)).map_or(0, |(file, buf)| file.read_blocks(block, buf, flags))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_read(
    file: *mut UdfFile,
    buf: *mut c_void,
    bytes: usize,
) -> isize {
    guard(-1, || {
        // SAFETY: null, or a handle of `udfread_file_open` that no other thread uses; null, or room
        // for `bytes` bytes.
        let (file, buf) = unsafe { (file.as_mut(), room(buf, Some(bytes))) };
        file.zip(buf).map_or(-1, |(file, buf)| file.read(buf))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_tell(file: *mut UdfFile) -> i64 {
    // SAFETY: null, or a handle of `udfread_file_open` that no other thread uses.
    unsafe { file.as_mut() }.map_or(-1, UdfFile::tell)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn udfread_file_seek(file: *mut UdfFile, pos: i64, whence: c_int) -> i64 {
    // SAFETY: as in `udfread_file_tell`.
    let file = unsafe { file.as_mut() };
    file.and_then(|file| file.seek(pos, whence)).unwrap_or(-1)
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
