//! Where the blocks come from: an image file, the program itself, or a drive.

use std::ffi::{c_int, c_void};
use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::path::Path;

use crate::drive::DvdDrive;
use crate::shared::path_of;
use crate::{BLOCK, Log};

/// `dvdcss_stream_cb` of the header.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct StreamCb {
    pub seek: Option<unsafe extern "C" fn(*mut c_void, u64) -> c_int>,
    pub read: Option<unsafe extern "C" fn(*mut c_void, *mut c_void, c_int) -> c_int>,
    pub readv: Option<unsafe extern "C" fn(*mut c_void, *const c_void, c_int) -> c_int>,
}

/// `struct iovec` of POSIX.
#[repr(C)]
pub struct IoVec {
    pub base: *mut c_void,
    pub len: usize,
}

pub enum Source {
    File(File),
    Stream(*mut c_void, StreamCb),
    Drive(Box<DvdDrive>),
}

impl Source {
    /// The image or the drive that `target` names.
    pub fn open(target: &[u8], log: &Log) -> io::Result<Self> {
        let path = path_of(target)?;
        if target.is_empty() || is_drive(&path) {
            match DvdDrive::open(&path, log) {
                Ok(drive) => return Ok(Source::Drive(Box::new(drive))),
                // A device that takes no commands can still be read, if it is one with a file.
                Err(e) if cfg!(unix) && !target.is_empty() => {
                    log.debug(&format!("no login, the device is read as a file: {e}"));
                }
                Err(e) => return Err(e),
            }
        }
        File::open(&path).map(Source::File)
    }

    /// Whether it can seek at all.
    pub fn seeks(&self) -> bool {
        !matches!(self, Source::Stream(_, StreamCb { seek: None, .. }))
    }

    /// What a drive says about the protection of its disc.
    pub fn protection(&self) -> Option<u8> {
        match self {
            Source::Drive(drive) => drive.protection,
            _ => None,
        }
    }

    /// Goes to `block` for the next read.
    pub fn seek(&mut self, block: u32) -> bool {
        let at = u64::from(block) * BLOCK as u64;
        match self {
            Source::File(file) => file.seek(SeekFrom::Start(at)).is_ok(),
            // SAFETY: the program gave this function and this handle to be called together, for as
            // long as the disc is open.
            Source::Stream(handle, cb) => cb
                .seek
                .is_some_and(|seek| unsafe { seek(*handle, at) } == 0),
            // A read names its place.
            Source::Drive(_) => true,
        }
    }

    /// Reads on from `block`, where the last seek or read ended, if that is known. Returns the
    /// bytes read: fewer at the end, or before a bad block.
    pub fn read(&mut self, block: Option<u32>, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Source::File(file) => read_file(file, buf),
            Source::Stream(handle, cb) => {
                let read = cb.read.ok_or(ErrorKind::Unsupported)?;
                // Whole blocks in what the function's `int` can ask for.
                let len = buf.len().min(c_int::MAX as usize / BLOCK * BLOCK);
                // SAFETY: as in `seek`; `buf` is writable for `len` bytes.
                let got = unsafe { read(*handle, buf.as_mut_ptr().cast(), len as c_int) };
                let got = usize::try_from(got).map_err(io::Error::other)?;
                Ok(got.min(len))
            }
            Source::Drive(drive) => {
                let block = block.ok_or(ErrorKind::InvalidInput)?;
                drive.read(block, buf)
            }
        }
    }
}

// Reads until `buf` is full or the file ends. An error counts only when no block was read.
fn read_file(file: &mut File, buf: &mut [u8]) -> io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        match file.read(&mut buf[done..]) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) if done < BLOCK => return Err(e),
            Err(_) => break,
        }
    }
    Ok(done)
}

#[cfg(unix)]
fn is_drive(path: &Path) -> bool {
    use std::os::unix::fs::FileTypeExt;
    std::fs::metadata(path).is_ok_and(|m| {
        let kind = m.file_type();
        kind.is_block_device() || kind.is_char_device()
    })
}

// `D:` or `D:\`.
#[cfg(not(unix))]
fn is_drive(path: &Path) -> bool {
    let name = path.as_os_str().as_encoded_bytes();
    matches!(name, [_, b':'] | [_, b':', b'\\'])
}
