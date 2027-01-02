//! An open image: where its blocks come from, and its folders under the names C programs get.

use std::collections::HashMap;
use std::ffi::{CString, c_int, c_void};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use udf::{DirEntry, FileMap, FileSectorSource, Partition, SectorRead, UdfFs};

use crate::BLOCK;
use crate::log::{ERROR, INFO, Log};

/// `struct udfread_block_input` of the header.
#[repr(C)]
pub struct BlockInput {
    pub close: Option<unsafe extern "C" fn(*mut BlockInput) -> c_int>,
    pub read: Option<unsafe extern "C" fn(*mut BlockInput, u32, *mut c_void, u32, c_int) -> c_int>,
    pub size: Option<unsafe extern "C" fn(*mut BlockInput) -> u32>,
}

/// Where the blocks come from: an image file, or the program, whose input is not null and stays
/// valid until `close`.
pub enum Input {
    File(FileSectorSource),
    Program(*mut BlockInput),
}

// SAFETY: the program's functions may be called from any thread, as the header says, and the lock
// around the input lets only one in at a time.
unsafe impl Send for Input {}

impl Input {
    fn read(&mut self, lba: u32, buf: &mut [u8], flags: c_int) -> io::Result<usize> {
        match *self {
            Input::File(ref mut file) => file.read_sectors(lba, buf, true).or_else(|e| {
                // What comes before the bad block, or the end of a cut image, still counts.
                let blocks = (lba..).zip(buf.as_chunks_mut::<BLOCK>().0);
                let read =
                    |(at, block): (u32, &mut [u8; BLOCK])| file.read_sectors(at, block, true).ok();
                match blocks.map_while(read).sum::<usize>() {
                    0 => Err(e),
                    bytes => Ok(bytes),
                }
            }),
            Input::Program(input) => {
                // SAFETY: the input is valid until `close`.
                let read = unsafe { (*input).read }.ok_or(io::ErrorKind::Unsupported)?;
                let blocks = (buf.len() / BLOCK) as u32;
                // SAFETY: the function takes its own input, and `buf` has room for `blocks` blocks.
                let got = unsafe { read(input, lba, buf.as_mut_ptr().cast(), blocks, flags) };
                match u32::try_from(got) {
                    Ok(got @ 1..) => Ok(got.min(blocks) as usize * BLOCK),
                    _ => Err(io::Error::other("the program's read failed")),
                }
            }
        }
    }

    /// Gives it back to the program.
    fn close(self) {
        if let Input::Program(input) = self {
            // SAFETY: the input is valid until this call, which is its last use.
            unsafe {
                if let Some(close) = (*input).close {
                    close(input);
                }
            }
        }
    }
}

impl SectorRead for Input {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        self.read(lba, buf, 0)
    }

    fn capacity_sectors(&self) -> u32 {
        match *self {
            Input::File(ref file) => file.capacity_sectors(),
            // SAFETY: the input is valid until `close`, and the function takes the input itself.
            Input::Program(input) => unsafe { (*input).size.map_or(0, |size| size(input)) },
        }
    }
}

/// An open image.
pub struct Disc {
    pub log: Arc<Log>,
    // `None` once the image is closed.
    input: Mutex<Option<Input>>,
    pub fs: UdfFs,
    pub volume_id: CString,
    // Those read so far, by the block of their File Entry.
    folders: Mutex<HashMap<u32, Arc<Folder>>>,
}

/// What is in a folder, in the order of the disc, under the names C programs get.
pub type Folder = Vec<(CString, DirEntry)>;

/// The blocks of an open image, which are read with the program's `flags`.
pub struct Blocks(pub Arc<Disc>, pub c_int);

impl SectorRead for Blocks {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        let mut input = self.0.input.lock().unwrap_or_else(PoisonError::into_inner);
        let input = input.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        input.read(lba, buf, self.1)
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }
}

impl Disc {
    /// Mounts `input`. It is dropped, not closed, when that fails.
    pub fn open(mut input: Input, partition: Partition, log: &Arc<Log>) -> udf::Result<Self> {
        let fs = udf::open_partition(&mut input, partition)?;
        let root = items(fs.read_folder(&mut input, &fs.root)?);
        Ok(Disc {
            log: Arc::clone(log),
            input: Mutex::new(Some(input)),
            volume_id: mutf8(&fs.volume_id),
            folders: Mutex::new(HashMap::from([(fs.root.meta_lba, root)])),
            fs,
        })
    }

    /// A file that is still open finds no input any more.
    pub fn close(&self) {
        let mut input = self.input.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(input) = input.take() {
            input.close();
        }
    }

    /// What `path` names; the root for a path of slashes alone.
    pub fn find(self: &Arc<Self>, path: &[u8]) -> Option<DirEntry> {
        let parts = path.split(|c| matches!(c, b'/' | b'\\'));
        let mut parts = parts.filter(|part| !part.is_empty());
        parts.try_fold(self.fs.root.clone(), |dir, part| {
            named(&self.folder(&dir)?, part)
        })
    }

    /// What is in the folder `dir`, read the first time. `None` for a file and, with a message, for
    /// a folder that cannot be read.
    pub fn folder(self: &Arc<Self>, dir: &DirEntry) -> Option<Arc<Folder>> {
        if !dir.is_dir {
            return None;
        }
        let mut folders = self.folders.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(folder) = folders.get(&dir.meta_lba) {
            return Some(Arc::clone(folder));
        }
        let read = self.fs.read_folder(&mut Blocks(Arc::clone(self), 0), dir);
        let folder = items(self.log.ok("read a folder", read)?);
        folders.insert(dir.meta_lba, Arc::clone(&folder));
        Some(folder)
    }

    /// Where a file is. `None`, with a message, for one that cannot be read, a folder and a link.
    pub fn map(self: &Arc<Self>, file: &DirEntry) -> Option<FileMap> {
        let refuse = |level, what| {
            self.log
                .print(level, format_args!("{what} does not open as a file"));
            None
        };
        if file.is_dir {
            return refuse(INFO, "a folder");
        }
        let map = self.fs.file_map(&mut Blocks(Arc::clone(self), 0), file);
        let map = self.log.ok("open a file", map)?;
        match map.is_link() {
            true => refuse(ERROR, "a symbolic link"),
            false => Some(map),
        }
    }
}

fn items(entries: Vec<DirEntry>) -> Arc<Folder> {
    let item = |entry: DirEntry| (mutf8(&entry.name), entry);
    Arc::new(entries.into_iter().map(item).collect())
}

/// What `name` is in a folder.
pub fn named(folder: &[(CString, DirEntry)], name: &[u8]) -> Option<DirEntry> {
    let (_, entry) = folder.iter().find(|item| item.0.as_bytes() == name)?;
    Some(entry.clone())
}

// A name in Modified UTF-8, as the header says: each UTF-16 unit on its own, so a character past
// U+FFFF takes six bytes and not the four of UTF-8, and a zero takes two.
pub fn mutf8(name: &str) -> CString {
    let mut out = Vec::with_capacity(name.len());
    for unit in name.encode_utf16() {
        let low = |shift: u16| 0x80 | ((unit >> shift) & 0x3F) as u8;
        match unit {
            1..0x80 => out.push(unit as u8),
            0 | 0x80..0x800 => out.extend([0xC0 | (unit >> 6) as u8, low(0)]),
            _ => out.extend([0xE0 | (unit >> 12) as u8, low(6), low(0)]),
        }
    }
    CString::new(out).unwrap_or_default()
}
