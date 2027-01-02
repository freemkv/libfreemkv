//! Where the blocks come from: an image file, the program itself, or a drive.

use std::ffi::{c_int, c_void};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;
use udf::{Fault, Image, SectorRead};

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
    File(Image<File>),
    Stream(Stream),
    Drive(Box<DvdDrive>),
}

impl Source {
    /// The image or the drive that `target` names.
    pub fn open(target: &[u8], log: &mut Log) -> io::Result<Self> {
        let path = path_of(target)?;
        if target.is_empty() || is_drive(&path) {
            match DvdDrive::open(&path, log) {
                Ok(drive) => return Ok(Source::Drive(Box::new(drive))),
                // A device that takes no commands can still be read, if it is one with a file.
                Err(e) if cfg!(unix) && !target.is_empty() => {
                    log.debug(&format!("no login, the device is read as a file: {e}"));
                }
                Err(e) => return Err(io::Error::other(e)),
            }
        }
        Ok(Source::File(Image::new(File::open(&path)?)?))
    }

    /// What a drive says about the protection of its disc.
    pub fn protection(&self) -> Option<u8> {
        match self {
            Source::Drive(drive) => drive.protection,
            _ => None,
        }
    }

    /// Goes to `block`. Only a program has to do something for it: every other read names its place.
    pub fn seek(&mut self, block: u32) -> bool {
        match self {
            Source::Stream(stream) => stream.seek(block),
            _ => true,
        }
    }
}

impl SectorRead for Source {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> io::Result<usize> {
        match self {
            Source::File(image) => image.read_sectors(lba, buf, retry),
            Source::Stream(stream) => stream.read(lba, buf),
            Source::Drive(disc) => {
                let left = disc.blocks.saturating_sub(lba) as usize;
                let count = (buf.len() / BLOCK).min(left).min(usize::from(u16::MAX));
                if count == 0 {
                    return Ok(0);
                }
                // A block alone gets every try that the drive has.
                let part = &mut buf[..count * BLOCK];
                let read = disc.drive.read(lba, count as u16, part, count == 1);
                read.map_err(io::Error::other)
            }
        }
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }

    fn fault(&self, error: &io::Error) -> Fault {
        let drive = error
            .get_ref()
            .and_then(|e| e.downcast_ref::<::drive::Error>());
        match (self, drive) {
            (Source::Stream(_), _) => Fault::Ended,
            (_, Some(e)) if e.is_scsi_transport_failure() => Fault::Ended,
            _ => Fault::Sector,
        }
    }
}

/// A disc that the program reads itself, and the block it stands at, if that is known.
pub struct Stream {
    handle: *mut c_void,
    cb: StreamCb,
    at: Option<u32>,
}

impl Stream {
    pub fn new(handle: *mut c_void, cb: StreamCb) -> Self {
        let mut stream = Stream {
            handle,
            cb,
            at: None,
        };
        stream.seek(0);
        // One that cannot seek is read from where it is.
        stream.at = Some(0);
        stream
    }

    fn seek(&mut self, block: u32) -> bool {
        let Some(seek) = self.cb.seek else {
            return false;
        };
        if self.at != Some(block) {
            // SAFETY: the program gave this function and this handle to be called together, for as
            // long as the disc is open.
            let moved = unsafe { seek(self.handle, u64::from(block) * BLOCK as u64) } == 0;
            self.at = moved.then_some(block);
        }
        self.at.is_some()
    }

    // Reads on until `buf` is full or the program has no more.
    fn read(&mut self, block: u32, buf: &mut [u8]) -> io::Result<usize> {
        if self.at != Some(block) && !self.seek(block) {
            return Err(ErrorKind::NotSeekable.into());
        }
        self.at = None;
        let mut done = 0;
        while done < buf.len() {
            match self.read_some(&mut buf[done..]) {
                Ok(0) => break,
                Ok(got) => done += got,
                Err(e) if done < BLOCK => return Err(e),
                Err(_) => return Ok(done),
            }
        }
        if done.is_multiple_of(BLOCK) {
            self.at = block.checked_add((done / BLOCK) as u32);
        }
        Ok(done)
    }

    fn read_some(&self, buf: &mut [u8]) -> io::Result<usize> {
        let len = buf.len().min(c_int::MAX as usize / BLOCK * BLOCK);
        let base = buf.as_mut_ptr().cast();
        let got = match (self.cb.read, self.cb.readv) {
            // SAFETY: as in `seek`; `buf` is writable for `len` bytes.
            (Some(read), _) => unsafe { read(self.handle, base, len as c_int) },
            (None, Some(readv)) => {
                let one = IoVec { base, len };
                // SAFETY: the same, with a list of one.
                unsafe { readv(self.handle, (&raw const one).cast(), 1) }
            }
            (None, None) => return Err(ErrorKind::Unsupported.into()),
        };
        let got = usize::try_from(got).map_err(io::Error::other)?;
        Ok(got.min(len))
    }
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
