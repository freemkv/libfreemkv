//! Every function through its C form, on images made here.

use super::*;
use css::test_util::{sector, title_vob};
use std::ffi::CString;
use std::ptr::{null, null_mut};

const A: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
const B: [u8; 5] = [0x07, 0x5A, 0xC3, 0x10, 0x88];

// Title A at block 2, title B at block 20, a clear title at block 30, and nothing else.
pub const TITLE_A: c_int = 2;
pub const TITLE_B: c_int = 20;
pub const TITLE_CLEAR: c_int = 30;
const BLOCKS: usize = 40;

// The image as it is stored and as it is meant to be read.
pub fn image() -> (Vec<u8>, Vec<u8>) {
    let (mut wire, mut plain) = (vec![0; BLOCKS * BLOCK], vec![0; BLOCKS * BLOCK]);
    let mut put = |at: c_int, w: &[u8], p: &[u8]| {
        let at = at as usize * BLOCK;
        wire[at..at + w.len()].copy_from_slice(w);
        plain[at..at + p.len()].copy_from_slice(p);
    };
    let (a, b) = (title_vob(&A, 1), title_vob(&B, 2));
    put(TITLE_A, &a.0, &a.1);
    put(TITLE_B, &b.0, &b.1);
    put(TITLE_CLEAR, &a.1, &a.1);
    (wire, plain)
}

// An open disc and its image file, which goes when this is dropped.
struct Open(*mut Dvdcss, #[allow(dead_code)] tempfile::NamedTempFile);

impl Drop for Open {
    fn drop(&mut self) {
        assert_eq!(unsafe { dvdcss_close(self.0) }, 0);
    }
}

fn open(bytes: &[u8]) -> Open {
    let file = tempfile::NamedTempFile::new().expect("file");
    std::fs::write(file.path(), bytes).expect("write");
    let path = CString::new(file.path().to_str().expect("path")).expect("path");
    let disc = unsafe { dvdcss_open(path.as_ptr()) };
    assert!(!disc.is_null());
    Open(disc, file)
}

pub fn error(disc: *mut Dvdcss) -> String {
    let text = unsafe { CStr::from_ptr(dvdcss_error(disc)) };
    text.to_str().expect("text").to_string()
}

// Reads `blocks` blocks: what the function returns, and the buffer.
pub fn read(disc: *mut Dvdcss, blocks: usize, flags: c_int) -> (c_int, Vec<u8>) {
    let mut buf = vec![0xEE; blocks * BLOCK];
    let got = unsafe { dvdcss_read(disc, buf.as_mut_ptr().cast(), blocks as c_int, flags) };
    (got, buf)
}

pub fn part(bytes: &[u8], at: c_int, blocks: usize) -> &[u8] {
    &bytes[at as usize * BLOCK..][..blocks * BLOCK]
}

#[test]
fn a_title_key_is_found_by_either_seek_flag_and_kept_by_its_start() {
    let (wire, plain) = image();
    let disc = open(&wire);
    assert_eq!(error(disc.0), "no error");
    for (title, flag) in [
        (TITLE_A, SEEK_KEY),
        (TITLE_B, SEEK_MPEG),
        (TITLE_A, SEEK_MPEG),
        (TITLE_CLEAR, SEEK_KEY),
        (TITLE_B, SEEK_KEY),
    ] {
        assert_eq!(unsafe { dvdcss_seek(disc.0, title, flag) }, title);
        let (got, buf) = read(disc.0, 7, READ_DECRYPT);
        assert_eq!(got, 7);
        assert!(buf == part(&plain, title, 7), "title at {title}");
    }
    assert_eq!(error(disc.0), "no error");
    assert_eq!(unsafe { &*disc.0 }.keys.len(), 3);
}

#[test]
fn without_the_flag_blocks_come_as_stored() {
    let (wire, _) = image();
    let disc = open(&wire);
    unsafe { dvdcss_seek(disc.0, TITLE_A, SEEK_KEY) };
    let (got, buf) = read(disc.0, 7, 0);
    assert_eq!(got, 7);
    assert!(buf == part(&wire, TITLE_A, 7));
}

// Programs look at the bits to see whether a block was descrambled. In a block that is no pack of
// a film the same place holds something else, and that stays.
#[test]
fn the_scrambling_bits_are_cleared_in_packs_and_nothing_else_is_changed() {
    let (mut wire, _) = image();
    wire[10 * BLOCK + 0x14] = 0xFF;
    let disc = open(&wire);
    unsafe { dvdcss_seek(disc.0, TITLE_A, SEEK_KEY) };
    let (_, buf) = read(disc.0, 9, READ_DECRYPT);
    let (packs, other) = buf.split_at(7 * BLOCK);
    assert!(packs.chunks(BLOCK).all(|b| b[0x14] & 0x30 == 0));
    assert!(other == part(&wire, TITLE_A + 7, 2));
    // Without a key nothing is changed, and the error says so.
    unsafe { dvdcss_seek(disc.0, TITLE_CLEAR, SEEK_KEY) };
    unsafe { dvdcss_seek(disc.0, TITLE_A, 0) };
    let (got, buf) = read(disc.0, 7, READ_DECRYPT);
    assert_eq!(got, 7);
    assert!(buf == part(&wire, TITLE_A, 7));
    assert_eq!(error(disc.0), "no key but found encrypted block");
}

#[test]
fn a_title_without_a_key_to_find_is_an_error_and_gets_no_other_key() {
    let (mut wire, _) = image();
    let sealed = sector(&A, false).0;
    wire[38 * BLOCK..39 * BLOCK].copy_from_slice(&sealed);
    let disc = open(&wire);
    unsafe { dvdcss_seek(disc.0, TITLE_A, SEEK_KEY) };
    assert!(unsafe { &*disc.0 }.key.is_some());
    for at in [38, 39, 5000, -3] {
        assert_eq!(unsafe { dvdcss_seek(disc.0, at, SEEK_KEY) }, -1, "{at}");
        assert_eq!(error(disc.0), "no CSS key found for this title");
    }
    assert_eq!(unsafe { dvdcss_seek(disc.0, 38, 0) }, 38);
    assert!(read(disc.0, 1, READ_DECRYPT).1 == sealed);
    assert_eq!(error(disc.0), "no key but found encrypted block");
}

#[test]
fn a_read_at_the_end_is_short_and_one_past_it_is_empty() {
    let (wire, _) = image();
    // Half a block at the end is no block.
    let disc = open(&wire[..wire.len() - 1000]);
    assert_eq!(unsafe { dvdcss_seek(disc.0, 36, 0) }, 36);
    assert_eq!(read(disc.0, 8, 0).0, 3);
    assert_eq!(read(disc.0, 8, 0).0, 0);
    assert_eq!(unsafe { dvdcss_seek(disc.0, 500, 0) }, 500);
    assert_eq!(read(disc.0, 1, READ_DECRYPT).0, 0);
    assert_eq!(unsafe { dvdcss_seek(disc.0, -1, 0) }, -1);
    assert_eq!(error(disc.0), "seek error");
    // Reads go on where the last one ended.
    assert_eq!(unsafe { dvdcss_seek(disc.0, 1, 0) }, 1);
    read(disc.0, 1, 0);
    assert!(read(disc.0, 1, 0).1 == part(&wire, 2, 1));
    assert_eq!(read(disc.0, 0, 0).0, 0);
}

#[test]
fn a_read_fills_many_buffers() {
    let (wire, plain) = image();
    let disc = open(&wire);
    unsafe { dvdcss_seek(disc.0, TITLE_A, SEEK_KEY) };
    let mut bufs = [
        vec![0u8; 2 * BLOCK],
        vec![],
        vec![0u8; BLOCK],
        vec![0u8; 4 * BLOCK],
    ];
    let mut list: Vec<IoVec> = bufs
        .iter_mut()
        .map(|b| IoVec {
            base: b.as_mut_ptr().cast(),
            len: b.len(),
        })
        .collect();
    let n = list.len() as c_int;
    let list_ptr = list.as_mut_ptr().cast();
    assert_eq!(
        unsafe { dvdcss_readv(disc.0, list_ptr, n, READ_DECRYPT) },
        7
    );
    // At the end only the first buffer is filled, by one block.
    unsafe { dvdcss_seek(disc.0, BLOCKS as c_int - 1, 0) };
    let mut end = [0u8; 2 * BLOCK];
    let mut one = IoVec {
        base: end.as_mut_ptr().cast(),
        len: end.len(),
    };
    assert_eq!(
        unsafe { dvdcss_readv(disc.0, (&raw mut one).cast(), 1, 0) },
        1
    );
    one.len = 100;
    assert_eq!(
        unsafe { dvdcss_readv(disc.0, (&raw mut one).cast(), 1, 0) },
        -1
    );
    drop(list);
    assert!(bufs.concat() == part(&plain, TITLE_A, 7));
}

// A disc in memory that the program reads, with the calls it got.
struct Memory {
    bytes: Vec<u8>,
    at: usize,
    seeks: usize,
    // At most this many bytes in one read.
    most: usize,
}

unsafe extern "C" fn mem_seek(memory: *mut c_void, at: u64) -> c_int {
    let m = unsafe { &mut *memory.cast::<Memory>() };
    m.seeks += 1;
    m.at = at as usize;
    c_int::from(m.at > m.bytes.len())
}

unsafe extern "C" fn mem_read(memory: *mut c_void, buf: *mut c_void, len: c_int) -> c_int {
    let m = unsafe { &mut *memory.cast::<Memory>() };
    let n = (len as usize).min(m.bytes.len() - m.at).min(m.most);
    unsafe { buf.cast::<u8>().copy_from(m.bytes[m.at..].as_ptr(), n) };
    m.at += n;
    n as c_int
}

unsafe extern "C" fn mem_readv(memory: *mut c_void, list: *const c_void, n: c_int) -> c_int {
    let list = unsafe { std::slice::from_raw_parts(list.cast::<IoVec>(), n as usize) };
    let each = list
        .iter()
        .map(|v| unsafe { mem_read(memory, v.base, v.len as c_int) });
    each.sum()
}

fn memory(bytes: Vec<u8>, most: usize) -> Memory {
    Memory {
        bytes,
        at: 0,
        seeks: 0,
        most,
    }
}

const ALL: StreamCb = StreamCb {
    seek: Some(mem_seek),
    read: Some(mem_read),
    readv: Some(mem_readv),
};

#[test]
fn a_program_can_read_the_disc_itself() {
    let (wire, plain) = image();
    for most in [usize::MAX, 3 * BLOCK, BLOCK + 100] {
        let mut mem = memory(wire.clone(), most);
        let mut cb = ALL;
        let handle: *mut c_void = (&raw mut mem).cast();
        let disc = unsafe { dvdcss_open_stream(handle, &mut cb) };
        assert!(!disc.is_null());
        for title in [TITLE_A, TITLE_B] {
            assert_eq!(unsafe { dvdcss_seek(disc, title, SEEK_KEY) }, title);
            let (mut all, mut left) = (Vec::new(), 7);
            while left > 0 {
                let (got, buf) = read(disc, left, READ_DECRYPT);
                assert!(got > 0, "{got}");
                all.extend_from_slice(&buf[..got as usize * BLOCK]);
                left -= got as usize;
            }
            assert!(all == part(&plain, title, 7), "title at {title}, {most}");
        }
        assert_eq!(unsafe { dvdcss_close(disc) }, 0);
    }
}

#[test]
fn a_stream_is_not_sought_where_it_stands() {
    let mut mem = memory(image().0, usize::MAX);
    let mut cb = ALL;
    let disc = unsafe { dvdcss_open_stream((&raw mut mem).cast(), &mut cb) };
    unsafe { dvdcss_seek(disc, 5, 0) };
    read(disc, 2, 0);
    assert_eq!(unsafe { dvdcss_seek(disc, 7, 0) }, 7);
    assert_eq!(unsafe { dvdcss_close(disc) }, 0);
    // To block 0 when it was opened, and to block 5.
    assert_eq!(mem.seeks, 2);
}

#[test]
fn a_seek_that_the_program_refuses_is_an_error() {
    let mut mem = memory(image().0, usize::MAX);
    let mut cb = ALL;
    let disc = unsafe { dvdcss_open_stream((&raw mut mem).cast(), &mut cb) };
    assert_eq!(unsafe { dvdcss_seek(disc, 5000, 0) }, -1);
    assert_eq!(error(disc), "seek error");
    assert_eq!(unsafe { dvdcss_seek(disc, 3, 0) }, 3);
    assert_eq!(unsafe { dvdcss_close(disc) }, 0);
}

#[test]
fn a_stream_reads_into_many_buffers_and_needs_its_functions() {
    let (wire, plain) = image();
    let mut mem = memory(wire, usize::MAX);
    let mut cb = ALL;
    let disc = unsafe { dvdcss_open_stream((&raw mut mem).cast(), &mut cb) };
    unsafe { dvdcss_seek(disc, TITLE_A, SEEK_KEY) };
    let mut buf = vec![0u8; 7 * BLOCK];
    let mut one = IoVec {
        base: buf.as_mut_ptr().cast(),
        len: buf.len(),
    };
    let list = (&raw mut one).cast();
    assert_eq!(unsafe { dvdcss_readv(disc, list, 1, READ_DECRYPT) }, 7);
    assert!(buf == part(&plain, TITLE_A, 7));
    unsafe { dvdcss_close(disc) };

    // A program may bring only one of the two reads.
    (cb.read, mem.at) = (None, 0);
    let disc = unsafe { dvdcss_open_stream((&raw mut mem).cast(), &mut cb) };
    assert_eq!(unsafe { dvdcss_seek(disc, TITLE_A, SEEK_KEY) }, TITLE_A);
    assert!(read(disc, 7, READ_DECRYPT).1 == part(&plain, TITLE_A, 7));
    unsafe { dvdcss_close(disc) };

    cb = StreamCb {
        seek: None,
        read: None,
        readv: None,
    };
    let disc = unsafe { dvdcss_open_stream((&raw mut mem).cast(), &mut cb) };
    assert!(!disc.is_null());
    assert_eq!(unsafe { dvdcss_seek(disc, 0, 0) }, -1);
    assert_eq!(read(disc, 1, 0).0, -1);
    assert_eq!(unsafe { dvdcss_readv(disc, list, 1, 0) }, -1);
    unsafe { dvdcss_close(disc) };
}

#[test]
fn an_image_counts_as_scrambled_with_no_other_protection() {
    let disc = open(&image().0);
    assert_eq!(unsafe { dvdcss_is_scrambled(disc.0) }, 1);
    assert_eq!(unsafe { dvdcss_get_encryption_type(disc.0) }, 0);
}

#[test]
fn null_and_what_cannot_be_opened_get_the_error_value() {
    unsafe {
        assert!(dvdcss_open(null()).is_null());
        assert!(dvdcss_open(c"/no/such/image.iso".as_ptr()).is_null());
        assert!(dvdcss_open_stream(null_mut(), null_mut()).is_null());
        let mut cb = ALL;
        assert!(dvdcss_open_stream(null_mut(), &mut cb).is_null());
        assert_eq!(dvdcss_close(null_mut()), -1);
        assert_eq!(dvdcss_seek(null_mut(), 0, 0), -1);
        let mut buf = [0u8; BLOCK];
        assert_eq!(dvdcss_read(null_mut(), buf.as_mut_ptr().cast(), 1, 0), -1);
        assert_eq!(dvdcss_readv(null_mut(), null_mut(), 1, 0), -1);
        assert_eq!(dvdcss_is_scrambled(null_mut()), 0);
        assert_eq!(error(null_mut()), "no disc");
    }
    let disc = open(&image().0);
    unsafe {
        assert_eq!(dvdcss_read(disc.0, null_mut(), 1, 0), -1);
        assert_eq!(dvdcss_readv(disc.0, null_mut(), 1, 0), -1);
        let mut buf = [0u8; BLOCK];
        assert_eq!(dvdcss_read(disc.0, buf.as_mut_ptr().cast(), -1, 0), -1);
    }
}

#[test]
fn the_environment_variables_take_their_values() {
    assert_eq!(title_only(None), Some(false));
    assert_eq!(title_only(Some("key")), Some(false));
    assert_eq!(title_only(Some("disc")), Some(false));
    assert_eq!(title_only(Some("title")), Some(true));
    assert_eq!(title_only(Some("keys")), None);
    assert_eq!(title_only(Some("")), None);
    for (text, level) in [("", 0), ("2", 2), (" 1x", 1), ("x", 0), ("-1", 0)] {
        assert_eq!(level_of(text), level, "{text:?}");
    }
}

// With the method "title" a program says itself where a title starts.
#[test]
fn the_method_title_looks_up_no_key_while_playing() {
    let (wire, _) = image();
    let disc = open(&wire);
    unsafe { &mut *disc.0 }.title_only = true;
    unsafe { dvdcss_seek(disc.0, TITLE_A, SEEK_MPEG) };
    assert!(read(disc.0, 7, READ_DECRYPT).1 == part(&wire, TITLE_A, 7));
    unsafe { dvdcss_seek(disc.0, TITLE_A, SEEK_KEY) };
    assert!(read(disc.0, 7, READ_DECRYPT).1 != part(&wire, TITLE_A, 7));
}
