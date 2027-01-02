//! An open image: where its blocks come from, and its folders under the names C programs get.

use std::collections::HashMap;
use std::ffi::{CString, c_int, c_void};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use udf::{DirEntry, FileMap, FileSectorSource, Partition, SectorRead, UdfFs, VolumeDescriptor};

use crate::BLOCK;
use crate::log::Log;

/// `struct udfread_block_input` of the header.
#[repr(C)]
pub struct BlockInput {
    pub close: Option<unsafe extern "C" fn(*mut BlockInput) -> c_int>,
    pub read: Option<unsafe extern "C" fn(*mut BlockInput, u32, *mut c_void, u32, c_int) -> c_int>,
    pub size: Option<unsafe extern "C" fn(*mut BlockInput) -> u32>,
}

/// Where the blocks come from.
pub enum Input {
    File(FileSectorSource),
    Program(Program),
}

/// An image that the program reads, and the flags of the read that is under way.
pub struct Program {
    input: *mut BlockInput,
    flags: c_int,
}

// SAFETY: the program's functions may be called from any thread, as the header says, and the lock
// around the input lets only one in at a time.
unsafe impl Send for Program {}

impl Input {
    /// `input` is not null, and stays valid until `close`.
    pub fn program(input: *mut BlockInput) -> Self {
        Input::Program(Program { input, flags: 0 })
    }

    fn set_flags(&mut self, flags: c_int) {
        if let Input::Program(program) = self {
            program.flags = flags;
        }
    }

    /// Gives it back to the program.
    fn close(self) {
        if let Input::Program(Program { input, .. }) = self {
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
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> io::Result<usize> {
        match self {
            Input::File(file) => match file.read_sectors(lba, buf, retry) {
                // What comes before the bad block, or the end of a cut image, still counts.
                Err(_) if buf.len() > BLOCK => {
                    let mut done = 0;
                    for (at, block) in (lba..).zip(buf.as_chunks_mut::<BLOCK>().0.iter_mut()) {
                        match file.read_sectors(at, block, retry) {
                            Ok(n) => done += n,
                            Err(e) if done == 0 => return Err(e),
                            Err(_) => break,
                        }
                    }
                    Ok(done)
                }
                read => read,
            },
            Input::Program(program) => program.read(lba, buf),
        }
    }

    fn capacity_sectors(&self) -> u32 {
        match self {
            Input::File(file) => file.capacity_sectors(),
            // SAFETY: the input is valid until `close`, and the function takes the input itself.
            Input::Program(p) => unsafe { (*p.input).size.map_or(0, |size| size(p.input)) },
        }
    }
}

impl Program {
    fn read(&self, lba: u32, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: the input is valid until `close`.
        let read = unsafe { (*self.input).read }.ok_or(io::ErrorKind::Unsupported)?;
        let mut done = 0;
        while let Some(left) = buf.get_mut(done..).filter(|left| left.len() >= BLOCK) {
            let blocks = (left.len() / BLOCK) as u32;
            let at = lba.saturating_add((done / BLOCK) as u32);
            // SAFETY: the function takes its own input, and `left` has room for `blocks` blocks.
            let got = unsafe { read(self.input, at, left.as_mut_ptr().cast(), blocks, self.flags) };
            match u32::try_from(got) {
                Ok(got @ 1..) => done += got.min(blocks) as usize * BLOCK,
                _ if done == 0 => return Err(io::Error::other("the program's read failed")),
                _ => break,
            }
        }
        Ok(done)
    }
}

/// An open image.
pub struct Disc {
    pub log: Arc<Log>,
    // `None` once the image is closed.
    input: Mutex<Option<Input>>,
    fs: UdfFs,
    pub volume_id: CString,
    pub volume_set_id: [u8; 128],
    // Those read so far, by the block of their File Entry.
    folders: Mutex<HashMap<u32, Arc<Folder>>>,
}

/// What is in a folder, in the order of the disc.
pub type Folder = Vec<Item>;

pub struct Item {
    pub name: CString,
    pub entry: DirEntry,
}

impl Disc {
    /// Mounts `input`. It is dropped, not closed, when that fails.
    pub fn open(mut input: Input, partition: Partition, log: &Arc<Log>) -> udf::Result<Self> {
        let fs = udf::open_partition(&mut input, partition)?;
        let root = items(fs.read_folder(&mut input, &fs.root)?);
        let names = ids(&mut input);
        let (volume_id, volume_set_id) =
            names.unwrap_or_else(|| (fs.volume_id.clone(), *fs.volume_set_id()));
        Ok(Disc {
            log: Arc::clone(log),
            input: Mutex::new(Some(input)),
            volume_id: mutf8(&volume_id),
            volume_set_id,
            folders: Mutex::new(HashMap::from([(fs.root.meta_lba, Arc::new(root))])),
            fs,
        })
    }

    pub fn close(&self) {
        let mut input = self.input.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(input) = input.take() {
            input.close();
        }
    }

    /// What `path` names; the root for a path of slashes alone.
    pub fn find(&self, path: &[u8]) -> Option<DirEntry> {
        let mut parts = path
            .split(|c| matches!(c, b'/' | b'\\'))
            .filter(|p| !p.is_empty());
        parts.try_fold(self.fs.root.clone(), |dir, part| {
            named(&self.folder(&dir)?, part)
        })
    }

    /// What is in the folder `dir`, read the first time. `None` for a file and, with a message, for
    /// a folder that cannot be read.
    pub fn folder(&self, dir: &DirEntry) -> Option<Arc<Folder>> {
        if !dir.is_dir {
            return None;
        }
        let mut folders = self.folders.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(folder) = folders.get(&dir.meta_lba) {
            return Some(Arc::clone(folder));
        }
        let mut input = self.input.lock().unwrap_or_else(PoisonError::into_inner);
        let read = self.fs.read_folder(input.as_mut()?, dir);
        let entries = read
            .map_err(|e| self.log.error(format_args!("cannot read a folder: {e}")))
            .ok()?;
        let folder = Arc::new(items(entries));
        folders.insert(dir.meta_lba, Arc::clone(&folder));
        Some(folder)
    }

    /// Where a file is. `None`, with a message, for one that cannot be read and for a link.
    pub fn map(&self, file: &DirEntry) -> Option<FileMap> {
        let mut input = self.input.lock().unwrap_or_else(PoisonError::into_inner);
        let input = input.as_mut()?;
        let map = match self.fs.is_link(input, file) {
            Ok(true) => {
                self.log.error(format_args!("cannot open a symbolic link"));
                return None;
            }
            Ok(false) => self.fs.file_map(input, file),
            Err(e) => Err(e),
        };
        map.map_err(|e| self.log.error(format_args!("cannot open a file: {e}")))
            .ok()
    }

    /// Reads whole blocks of a file from `first` on. Returns how many were read.
    pub fn read(&self, map: &FileMap, first: u64, buf: &mut [u8], flags: c_int) -> usize {
        if map.inline().is_some() {
            self.log.error(format_args!(
                "a file without blocks of its own cannot be read by block"
            ));
            return 0;
        }
        let mut input = self.input.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(input) = input.as_mut() else {
            return 0;
        };
        self.log.trace(format_args!(
            "read {} bytes of a file from block {first}",
            buf.len()
        ));
        input.set_flags(flags);
        let blocks = map.size().div_ceil(BLOCK as u64);
        let wanted = buf.len() / BLOCK;
        let buf = &mut buf[..wanted * BLOCK];
        let mut done = 0;
        while done < wanted {
            let at = first + done as u64;
            let left = &mut buf[done * BLOCK..];
            if map.lba(at).is_none() {
                // Never recorded, or past the end.
                if at >= blocks {
                    self.log
                        .error(format_args!("block {at} is outside of the file"));
                    break;
                }
                left[..BLOCK].fill(0);
                done += 1;
                continue;
            }
            match map.read_sectors(input, at, left) {
                Ok(n) if n >= BLOCK => done += n / BLOCK,
                _ => {
                    self.log
                        .error(format_args!("cannot read block {at} of a file"));
                    break;
                }
            }
        }
        input.set_flags(0);
        done
    }
}

type Ids = (String, [u8; 128]);

// The names of the volume and of its set as libudfread finds them. It wants all three descriptors
// under one number, which ECMA-167 does not ask for. Where a sequence has no such set it goes on to
// the reserve, and the last names count, which are others in an image of genisoimage.
fn ids(input: &mut Input) -> Option<Ids> {
    let mut last = None;
    for reserve in [false, true] {
        let found = udf::volume_descriptors(input, reserve).unwrap_or_default();
        let mut whole: Option<(u32, Ids)> = None;
        for set in found.chunk_by(|a, b| a.0 == b.0) {
            let (number, mut names) = (set[0].0, None);
            let (mut partition, mut logical) = (false, false);
            for (_, descriptor) in set {
                match descriptor {
                    VolumeDescriptor::Primary {
                        volume_id,
                        volume_set_id,
                    } => names = Some((volume_id.clone(), *volume_set_id)),
                    VolumeDescriptor::Partition => partition = true,
                    VolumeDescriptor::LogicalVolume => logical = true,
                }
            }
            let Some(names) = names else { continue };
            if !(partition && logical) {
                last = Some(names);
            } else if whole.as_ref().is_none_or(|w| number > w.0) {
                whole = Some((number, names));
            }
        }
        if let Some((_, names)) = whole {
            return Some(names);
        }
    }
    last
}

fn items(entries: Vec<DirEntry>) -> Folder {
    let item = |entry: DirEntry| Item {
        name: mutf8(&entry.name),
        entry,
    };
    entries.into_iter().map(item).collect()
}

/// What `name` is in a folder.
pub fn named(folder: &[Item], name: &[u8]) -> Option<DirEntry> {
    let item = folder.iter().find(|i| i.name.as_bytes() == name);
    Some(item?.entry.clone())
}

// A name as C programs get it: each UTF-16 unit on its own, so a character past U+FFFF takes six
// bytes and not the four of UTF-8.
pub fn mutf8(name: &str) -> CString {
    let mut out = Vec::with_capacity(name.len());
    for unit in name.encode_utf16() {
        let low = |shift: u16| 0x80 | ((unit >> shift) & 0x3F) as u8;
        match unit {
            0..0x80 => out.push(unit as u8),
            0x80..0x800 => out.extend([0xC0 | (unit >> 6) as u8, low(0)]),
            _ => out.extend([0xE0 | (unit >> 12) as u8, low(6), low(0)]),
        }
    }
    CString::new(out).unwrap_or_default()
}
