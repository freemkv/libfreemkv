//! Files of the disc and of the user, opened by a function that the program can replace.

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::ptr::null_mut;
use std::sync::{Mutex, PoisonError};

use crate::shared::{guard, path_of};

/// `AACS_FILE_H` of the header.
#[repr(C)]
pub struct FileH {
    pub own: *mut c_void,
    pub close: Option<unsafe extern "C" fn(*mut FileH)>,
    pub seek: Option<unsafe extern "C" fn(*mut FileH, i64, i32) -> i64>,
    pub tell: Option<unsafe extern "C" fn(*mut FileH) -> i64>,
    pub eof: Option<unsafe extern "C" fn(*mut FileH) -> c_int>,
    pub read: Option<unsafe extern "C" fn(*mut FileH, *mut u8, i64) -> i64>,
    pub write: Option<unsafe extern "C" fn(*mut FileH, *const u8, i64) -> i64>,
}

/// `AACS_FILE_OPEN`: a path and a mode as for `fopen`.
pub type FileOpen = unsafe extern "C" fn(*const c_char, *const c_char) -> *mut FileH;

/// `AACS_FILE_OPEN2`: a handle of the program and a path from the root of the disc.
pub type FileOpen2 = unsafe extern "C" fn(*mut c_void, *const c_char) -> *mut FileH;

static OPEN: Mutex<FileOpen> = Mutex::new(open_native);

/// Opens all files with `open` from now on, or as at first without one. Returns what did so before.
pub fn register(open: Option<FileOpen>) -> FileOpen {
    let mut current = OPEN.lock().unwrap_or_else(PoisonError::into_inner);
    std::mem::replace(&mut *current, open.unwrap_or(open_native))
}

/// An open file, closed when this is dropped.
pub struct Handle(*mut FileH);

const SEEK_SET: i32 = 0;
const SEEK_CUR: i32 = 1;
const SEEK_END: i32 = 2;

impl Handle {
    pub fn open(path: &Path, mode: &CStr) -> Option<Self> {
        let path = CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
        let open = *OPEN.lock().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: the function was registered for this, and both are C strings.
        Self::new(unsafe { open(path.as_ptr(), mode.as_ptr()) })
    }

    /// `file` is NULL, or a file that is this one's to close.
    pub fn new(file: *mut FileH) -> Option<Self> {
        // Not `then_some`: that makes a handle of NULL too, and drops it.
        (!file.is_null()).then(|| Handle(file))
    }

    /// The size of the file, which stands at its start.
    pub fn size(&mut self) -> Option<u64> {
        // SAFETY: the file is open until `drop`, and its functions take the file itself.
        let size = unsafe {
            let (seek, tell) = ((*self.0).seek?, (*self.0).tell?);
            let end = (seek(self.0, 0, SEEK_END) >= 0).then(|| tell(self.0))?;
            (seek(self.0, 0, SEEK_SET) >= 0).then_some(end)?
        };
        u64::try_from(size).ok()
    }

    /// Writes `data`, which is all of the file.
    pub fn write(&mut self, data: &[u8]) -> Option<()> {
        // SAFETY: as in `size`; `data` is readable for its length.
        let wrote = unsafe {
            let write = (*self.0).write?;
            let wrote = write(self.0, data.as_ptr(), data.len() as i64);
            // A write of nothing flushes the file.
            (write(self.0, data.as_ptr(), 0) == 0).then_some(wrote)?
        };
        (wrote == data.len() as i64).then_some(())
    }
}

impl Read for Handle {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: as in `size`.
        let read = unsafe { (*self.0).read }.ok_or(ErrorKind::Unsupported)?;
        // SAFETY: as in `size`; `buf` is writable for its length.
        let got = unsafe { read(self.0, buf.as_mut_ptr(), buf.len() as i64) };
        let got = usize::try_from(got).map_err(io::Error::other)?;
        Ok(got.min(buf.len()))
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: the file is open, and not used after this.
        unsafe {
            if let Some(close) = (*self.0).close {
                close(self.0);
            }
        }
    }
}

// ── A file of the system ────────────────────────────────────────────────────

// Behind `own`.
struct Native {
    file: File,
    ended: bool,
}

/// What opens files until the program registers a function of its own.
pub unsafe extern "C" fn open_native(path: *const c_char, mode: *const c_char) -> *mut FileH {
    guard(null_mut(), || {
        if path.is_null() || mode.is_null() {
            return null_mut();
        }
        // SAFETY: not null, and the header asks for C strings.
        let (path, mode) = unsafe { (CStr::from_ptr(path), CStr::from_ptr(mode)) };
        let writes = mode.to_bytes().starts_with(b"w");
        let file = path_of(path.to_bytes()).and_then(|path| match writes {
            true => File::create(path),
            false => File::open(path),
        });
        let Ok(file) = file else { return null_mut() };
        let native = Native { file, ended: false };
        Box::into_raw(Box::new(FileH {
            own: Box::into_raw(Box::new(native)).cast(),
            close: Some(close_native),
            seek: Some(seek_native),
            tell: Some(tell_native),
            eof: Some(eof_native),
            read: Some(read_native),
            write: Some(write_native),
        }))
    })
}

/// The file behind `file`.
///
/// # Safety
/// `file` comes from `open_native`, is open, and no other thread uses it.
unsafe fn native<'a>(file: *mut FileH) -> &'a mut Native {
    // SAFETY: the caller's word; `open_native` put a `Native` there.
    unsafe { &mut *(*file).own.cast::<Native>() }
}

unsafe extern "C" fn close_native(file: *mut FileH) {
    guard((), || {
        // SAFETY: `open_native` made both from a Box, and a file is closed once.
        unsafe {
            let file = Box::from_raw(file);
            drop(Box::from_raw(file.own.cast::<Native>()));
        }
    })
}

unsafe extern "C" fn seek_native(file: *mut FileH, offset: i64, origin: i32) -> i64 {
    guard(-1, || {
        // SAFETY: an open file of `open_native`, as for every function it puts there.
        let native = unsafe { native(file) };
        let to = match origin {
            SEEK_SET => match u64::try_from(offset) {
                Ok(offset) => SeekFrom::Start(offset),
                Err(_) => return -1,
            },
            SEEK_CUR => SeekFrom::Current(offset),
            SEEK_END => SeekFrom::End(offset),
            _ => return -1,
        };
        native.ended = false;
        native.file.seek(to).map_or(-1, |at| at as i64)
    })
}

unsafe extern "C" fn tell_native(file: *mut FileH) -> i64 {
    // SAFETY: as in `seek_native`.
    guard(-1, || unsafe { seek_native(file, 0, SEEK_CUR) })
}

unsafe extern "C" fn eof_native(file: *mut FileH) -> c_int {
    // SAFETY: as in `seek_native`.
    c_int::from(unsafe { native(file) }.ended)
}

unsafe extern "C" fn read_native(file: *mut FileH, buf: *mut u8, size: i64) -> i64 {
    guard(-1, || {
        // SAFETY: as in `seek_native`.
        let native = unsafe { native(file) };
        let Some(size) = usize::try_from(size).ok().filter(|_| !buf.is_null()) else {
            return -1;
        };
        // SAFETY: not null, and the caller gives room for `size` bytes. Any byte is a valid u8.
        let buf = unsafe { std::slice::from_raw_parts_mut(buf, size) };
        let mut done = 0;
        while done < size {
            match native.file.read(&mut buf[done..]) {
                Ok(0) => {
                    native.ended = true;
                    break;
                }
                Ok(n) => done += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) if done == 0 => return -1,
                Err(_) => break,
            }
        }
        done as i64
    })
}

unsafe extern "C" fn write_native(file: *mut FileH, buf: *const u8, size: i64) -> i64 {
    guard(-1, || {
        // SAFETY: as in `seek_native`.
        let native = unsafe { native(file) };
        let Some(len) = usize::try_from(size).ok().filter(|_| !buf.is_null()) else {
            return -1;
        };
        // SAFETY: not null, and the caller gives `size` bytes.
        let data = unsafe { std::slice::from_raw_parts(buf, len) };
        native.file.write_all(data).map_or(-1, |()| size)
    })
}
