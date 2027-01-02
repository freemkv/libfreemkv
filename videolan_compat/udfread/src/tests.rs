//! Every function through its C form, on images made here.

use super::*;
use std::ffi::CString;
use std::ptr::null;
use udf::SectorRead;
use udf::fixture::{
    PART_START, build_file_icb, build_file_icb_ads, dir, file_ads, file_with, volume,
};

const SECTORS: usize = PART_START as usize + 1000;

// Bytes of which no two blocks are alike.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i / 7 + i / BLOCK) as u8).collect()
}

// `/BIG` in three parts, the second never recorded; `/Sub/small`; `/Sub/inline`, in its File
// Entry; `/Sub/link`, a symbolic link; `/EMPTY`.
fn image() -> (Vec<u8>, Vec<u8>) {
    let ads = [(500, 2 * 2048), (600, 2048), (700, 3000)];
    let sub = vec![
        file_with("small", 30, 800, b"some text".to_vec(), true),
        file_ads("inline", 31, &[], false),
        file_ads("link", 32, &[], false),
    ];
    let root = dir(
        "",
        10,
        vec![
            file_ads("BIG", 20, &ads, false),
            file_ads("EMPTY", 21, &[], false),
        ],
        vec![dir("Sub", 14, sub, vec![])],
    );
    let mut disc = volume(&root);
    let mut put = |lba: u32, bytes: &[u8]| disc.put_bytes(PART_START + lba, bytes);
    let mut big = pattern(3 * BLOCK + 3000);
    big[2 * BLOCK..3 * BLOCK].fill(0);
    put(500, &big[..2 * BLOCK]);
    put(600, &[0xEE; BLOCK]);
    put(700, &big[3 * BLOCK..]);
    let mut fe = build_file_icb_ads(&ads, false);
    fe[224..228].copy_from_slice(&((1u32 << 30) | 2048).to_le_bytes());
    put(20, &fe);
    let mut fe = build_file_icb(5, 0, false);
    fe[34] = 3;
    fe[212..216].copy_from_slice(&5u32.to_le_bytes());
    fe[216..221].copy_from_slice(b"hello");
    put(31, &fe);
    fe[27] = 12;
    put(32, &fe);
    // The Primary Volume Descriptor, with the names of the disc and of its set.
    let mut pvd = [0u8; 2048];
    pvd[0] = 1;
    pvd[24..30].copy_from_slice(b"\x08MY_CD");
    pvd[55] = 6;
    pvd[72..200].copy_from_slice(&(0..128).collect::<Vec<u8>>());
    disc.put_bytes(34, &pvd);
    disc.put_bytes(35, &[8, 0]);
    let mut bytes = vec![0; SECTORS * BLOCK];
    disc.read_sectors(0, &mut bytes, true).expect("image");
    (bytes, big)
}

// An image that the program reads, and what it was asked.
#[repr(C)]
struct Memory {
    input: BlockInput,
    bytes: Vec<u8>,
    // Blocks that cannot be read.
    bad: Vec<u32>,
    // At most this many blocks in one read.
    most: u32,
    flags: Vec<c_int>,
    closed: usize,
}

unsafe extern "C" fn mem_close(input: *mut BlockInput) -> c_int {
    unsafe { &mut *input.cast::<Memory>() }.closed += 1;
    0
}

unsafe extern "C" fn mem_size(input: *mut BlockInput) -> u32 {
    (unsafe { &*input.cast::<Memory>() }.bytes.len() / BLOCK) as u32
}

unsafe extern "C" fn mem_read(
    input: *mut BlockInput,
    lba: u32,
    buf: *mut c_void,
    blocks: u32,
    flags: c_int,
) -> c_int {
    let m = unsafe { &mut *input.cast::<Memory>() };
    m.flags.push(flags);
    let blocks = blocks.min(m.most);
    let good = (lba..lba + blocks)
        .take_while(|at| !m.bad.contains(at))
        .count();
    let Some(from) = m
        .bytes
        .get(lba as usize * BLOCK..(lba as usize + good) * BLOCK)
    else {
        return -1;
    };
    unsafe { buf.cast::<u8>().copy_from(from.as_ptr(), from.len()) };
    good as c_int
}

fn memory(bytes: Vec<u8>) -> Box<Memory> {
    Box::new(Memory {
        input: BlockInput {
            close: Some(mem_close),
            read: Some(mem_read),
            size: Some(mem_size),
        },
        bytes,
        bad: Vec::new(),
        most: u32::MAX,
        flags: Vec::new(),
        closed: 0,
    })
}

// A handle whose messages go nowhere.
fn quiet() -> *mut Udfread {
    let udf = udfread_init();
    assert!(!udf.is_null());
    assert_eq!(unsafe { udfread_set_log_level(udf, log::NONE) }, 0);
    udf
}

// The image opened from memory. The memory comes back from `close`.
struct Open(*mut Udfread, *mut Memory);

fn open(memory: Box<Memory>) -> Open {
    let (udf, memory) = (quiet(), Box::into_raw(memory));
    assert_eq!(unsafe { udfread_open_input(udf, memory.cast()) }, 0);
    Open(udf, memory)
}

impl Open {
    fn close(self) -> Box<Memory> {
        unsafe { udfread_close(self.0) };
        unsafe { Box::from_raw(self.1) }
    }

    fn file(&self, path: &str) -> *mut UdfFile {
        let path = CString::new(path).expect("path");
        unsafe { udfread_file_open(self.0, path.as_ptr()) }
    }

    fn dir(&self, path: &str) -> *mut UdfDir {
        let path = CString::new(path).expect("path");
        unsafe { udfread_opendir(self.0, path.as_ptr()) }
    }
}

// The entries a folder has left: type and name.
fn names(dir: *mut UdfDir) -> Vec<(c_uint, String)> {
    let mut entry = Dirent {
        kind: 9,
        name: null(),
    };
    let mut out = Vec::new();
    while !unsafe { udfread_readdir(dir, &mut entry) }.is_null() {
        let name = unsafe { CStr::from_ptr(entry.name) };
        out.push((entry.kind, name.to_str().expect("name").to_string()));
    }
    out
}

fn read(file: *mut UdfFile, bytes: usize) -> (isize, Vec<u8>) {
    let mut buf = vec![0xEE; bytes];
    let got = unsafe { udfread_file_read(file, buf.as_mut_ptr().cast(), bytes) };
    (got, buf)
}

fn blocks(file: *mut UdfFile, first: u32, n: u32, flags: c_int) -> (u32, Vec<u8>) {
    let mut buf = vec![0xEE; n as usize * BLOCK];
    let got = unsafe { udfread_read_blocks(file, buf.as_mut_ptr().cast(), first, n, flags) };
    (got, buf)
}

#[test]
fn folders_list_their_entries_in_the_order_of_the_disc() {
    let disc = open(memory(image().0));
    let root = disc.dir("/");
    let want = [(DT_REG, "BIG"), (DT_REG, "EMPTY"), (DT_DIR, "Sub")];
    let want = want.map(|(kind, name)| (kind, name.to_string()));
    assert_eq!(names(root), want);
    assert!(names(root).is_empty());
    unsafe { udfread_rewinddir(root) };
    assert_eq!(names(root).len(), 3);
    let sub = unsafe { udfread_opendir_at(root, c"Sub".as_ptr()) };
    let files = names(sub);
    assert_eq!(
        files.iter().map(|f| &f.1[..]).collect::<Vec<_>>(),
        ["small", "inline", "link"]
    );
    for path in ["Sub", "/Sub/", "\\Sub", "//Sub"] {
        let dir = disc.dir(path);
        assert_eq!(names(dir), files, "{path}");
        unsafe { udfread_closedir(dir) };
    }
    for path in ["", "/sub", "/BIG", "/Sub/small", "/none"] {
        assert!(disc.dir(path).is_null(), "{path}");
    }
    for name in [c"BIG", c"sub", c""] {
        assert!(unsafe { udfread_opendir_at(root, name.as_ptr()) }.is_null());
    }
    unsafe { udfread_closedir(sub) };
    unsafe { udfread_closedir(root) };
    assert_eq!(disc.close().closed, 1);
}

// Each is read when the program asks for it, so a damaged one costs the others nothing.
#[test]
fn a_folder_opens_at_any_depth_unless_it_is_damaged() {
    let deepest = dir(
        "D",
        40,
        vec![file_with("F", 30, 500, b"deep".to_vec(), false)],
        vec![],
    );
    let deep = (21..33).fold(deepest, |below, n| dir("D", 2 * n, vec![], vec![below]));
    let empty = dir("Empty", 12, vec![], vec![]);
    let damaged = dir("Damaged", 14, vec![], vec![]);
    let mut disc = volume(&dir("", 10, vec![], vec![deep, empty, damaged]));
    disc.put_bytes(PART_START + 13, &[0; 2048]);
    disc.put_bytes(PART_START + 15, &[0xEE; 2048]);
    let mut bytes = vec![0; SECTORS * BLOCK];
    disc.read_sectors(0, &mut bytes, true).expect("image");

    let disc = open(memory(bytes));
    let (root, empty) = (disc.dir("/"), disc.dir("/Empty"));
    assert_eq!((names(root).len(), names(empty).len()), (3, 0));
    assert!(disc.dir("/Damaged").is_null());
    let file = disc.file(&format!("{}/F", "/D".repeat(13)));
    assert_eq!(read(file, 4), (4, b"deep".to_vec()));
    unsafe { udfread_file_close(file) };
    for dir in [root, empty] {
        unsafe { udfread_closedir(dir) };
    }
    disc.close();
}

#[test]
fn files_open_by_path_and_by_folder() {
    let disc = open(memory(image().0));
    let sub = disc.dir("/Sub");
    for file in [disc.file("/Sub/small"), disc.file("Sub\\small"), unsafe {
        udfread_file_openat(sub, c"small".as_ptr())
    }] {
        assert!(!file.is_null());
        assert_eq!(unsafe { udfread_file_size(file) }, 9);
        assert_eq!(read(file, 9), (9, b"some text".to_vec()));
        unsafe { udfread_file_close(file) };
    }
    for path in [
        "",
        "/",
        "/Sub",
        "/Sub/SMALL",
        "/Sub/link",
        "/BIG/x",
        "/none/x",
    ] {
        assert!(disc.file(path).is_null(), "{path}");
    }
    for name in [c"none", c"link", c""] {
        assert!(unsafe { udfread_file_openat(sub, name.as_ptr()) }.is_null());
    }
    unsafe { udfread_closedir(sub) };
    disc.close();
}

#[test]
fn a_file_reads_from_any_place_in_any_size() {
    let (bytes, big) = image();
    let disc = open(memory(bytes));
    let file = disc.file("/BIG");
    let size = big.len();
    assert_eq!(unsafe { udfread_file_size(file) }, size as i64);
    for at in [0, 1, 2047, 2048, 4000, 4096, 6143, 6144, 9000] {
        for len in [1, 40, 2048, 3000, 20_000] {
            assert_eq!(
                unsafe { udfread_file_seek(file, at as i64, SEEK_SET) },
                at as i64
            );
            let n = len.min(size - at);
            let (got, buf) = read(file, len);
            assert_eq!(got, n as isize, "{len} at {at}");
            assert!(buf[..n] == big[at..at + n], "{len} at {at}");
            assert_eq!(unsafe { udfread_file_tell(file) }, (at + n) as i64);
        }
    }
    assert_eq!(read(file, 10).0, 0);
    unsafe { udfread_file_close(file) };
    disc.close();
}

#[test]
fn a_seek_goes_from_each_end_and_past_the_file_but_not_before_it() {
    let disc = open(memory(image().0));
    let file = disc.file("/Sub/small");
    let seek = |by, whence| unsafe { udfread_file_seek(file, by, whence) };
    assert_eq!(seek(-4, SEEK_END), 5);
    assert_eq!(read(file, 10).0, 4);
    assert_eq!(seek(-2, SEEK_CUR), 7);
    for (by, whence) in [
        (-10, SEEK_END),
        (-1, SEEK_SET),
        (0, 3),
        (i64::MAX, SEEK_CUR),
    ] {
        assert_eq!(seek(by, whence), -1);
    }
    assert_eq!(unsafe { udfread_file_tell(file) }, 7);
    assert_eq!(seek(100, SEEK_SET), 100);
    assert_eq!(read(file, 10).0, 0);
    unsafe { udfread_file_close(file) };
    disc.close();
}

#[test]
fn a_file_in_its_file_entry_has_bytes_and_no_blocks() {
    let disc = open(memory(image().0));
    let file = disc.file("/Sub/inline");
    assert_eq!(unsafe { udfread_file_seek(file, 1, SEEK_SET) }, 1);
    let (got, buf) = read(file, 10);
    assert_eq!((got, &buf[..4]), (4, &b"ello"[..]));
    assert_eq!(unsafe { udfread_file_lba(file, 0) }, 0);
    assert_eq!(blocks(file, 0, 1, 0).0, 0);
    unsafe { udfread_file_close(file) };
    disc.close();
}

#[test]
fn blocks_come_from_their_place_with_the_flags_of_the_program() {
    let (bytes, big) = image();
    let mut mem = memory(bytes);
    mem.most = 1;
    let disc = open(mem);
    let file = disc.file("/BIG");
    let lbas: Vec<u32> = (0..7)
        .map(|n| unsafe { udfread_file_lba(file, n) })
        .collect();
    let at = |lba| PART_START + lba;
    assert_eq!(lbas, [at(500), at(501), 0, at(700), at(701), 0, 0]);
    // The last block is padded, and there is none after it.
    let (got, buf) = blocks(file, 0, 7, 5);
    assert_eq!(got, 5);
    assert!(buf[..big.len()] == big[..]);
    assert_eq!(blocks(file, 2, 1, 0), (1, vec![0; BLOCK]));
    assert_eq!(blocks(file, 9, 1, 0).0, 0);
    assert_eq!(blocks(file, 0, 0, 0).0, 0);
    unsafe { udfread_file_close(file) };
    let flags = disc.close().flags;
    assert_eq!(flags.iter().filter(|&&f| f == 5).count(), 4);
    assert!(flags.iter().all(|&f| f == 5 || f == 0));
}

#[test]
fn a_bad_block_ends_a_read_and_keeps_what_came_before() {
    let (bytes, big) = image();
    let mut mem = memory(bytes);
    mem.bad = vec![PART_START + 501];
    let disc = open(mem);
    let file = disc.file("/BIG");
    assert_eq!(blocks(file, 0, 5, 0).0, 1);
    assert_eq!(blocks(file, 1, 1, 0).0, 0);
    let (got, buf) = read(file, 9000);
    assert_eq!(got, BLOCK as isize);
    assert!(buf[..BLOCK] == big[..BLOCK]);
    assert_eq!(read(file, 10).0, -1);
    assert_eq!(read(file, 9000).0, -1);
    assert_eq!(unsafe { udfread_file_tell(file) }, BLOCK as i64);
    unsafe { udfread_file_close(file) };
    disc.close();
}

#[test]
fn an_image_file_opens_by_its_path() {
    let (bytes, big) = image();
    let file = tempfile::NamedTempFile::new().expect("file");
    // It ends inside the last part of `/BIG`.
    let end = (PART_START as usize + 701) * BLOCK;
    std::fs::write(file.path(), &bytes[..end]).expect("write");
    let path = CString::new(file.path().to_str().expect("path")).expect("path");
    let udf = quiet();
    assert_eq!(unsafe { udfread_open(udf, path.as_ptr()) }, 0);
    assert_eq!(unsafe { udfread_open(udf, path.as_ptr()) }, -1);
    let f = unsafe { udfread_file_open(udf, c"/BIG".as_ptr()) };
    let (got, buf) = blocks(f, 0, 5, 0);
    assert_eq!(got, 4);
    assert!(buf[..4 * BLOCK] == big[..4 * BLOCK]);
    unsafe { udfread_file_close(f) };
    unsafe { udfread_close(udf) };
    let udf = quiet();
    for path in [c"", c"/no/such/image.iso"] {
        assert_eq!(unsafe { udfread_open(udf, path.as_ptr()) }, -1);
    }
    unsafe { udfread_close(udf) };
}

#[test]
fn the_names_of_the_disc_and_of_its_set() {
    let udf = quiet();
    assert!(unsafe { udfread_get_volume_id(udf) }.is_null());
    unsafe { udfread_close(udf) };
    let disc = open(memory(image().0));
    let name = unsafe { CStr::from_ptr(udfread_get_volume_id(disc.0)) };
    assert_eq!(name, c"MY_CD");
    let mut set = [0xEEu8; 200];
    let get = |buf: *mut u8, size| unsafe { udfread_get_volume_set_id(disc.0, buf.cast(), size) };
    assert_eq!(get(set.as_mut_ptr(), 3), 128);
    assert_eq!(set[..4], [0, 1, 2, 0xEE]);
    assert_eq!(get(set.as_mut_ptr(), 200), 128);
    assert_eq!(set[..128], (0..128).collect::<Vec<u8>>());
    assert_eq!(set[128], 0xEE);
    assert_eq!(get(null_mut(), 200), 0);
    disc.close();
}

// The reserve copy of the descriptors counts only when the main one is damaged (ECMA-167 3/8.4.2).
// Here it names another set, as in an image of genisoimage.
#[test]
fn the_names_are_those_of_the_main_copy() {
    // The numbers of the partition, the logical volume and the primary descriptor.
    for numbers in [[2, 3, 0], [1, 1, 1]] {
        let mut bytes = image().0;
        for (copy, set) in [(32, 0xAA), (64, 0xBB)] {
            for (n, number) in numbers.into_iter().enumerate() {
                let (from, to) = ((32 + n) * BLOCK, (copy + n) * BLOCK);
                bytes.copy_within(from..from + BLOCK, to);
                let block = &mut bytes[to..to + BLOCK];
                block[16] = number;
                if block[0] == 1 {
                    block[72..200].fill(set);
                }
                block[4] = udf::image::tag_checksum(block);
            }
        }
        for (field, value) in [(16, 16 * 2048), (20, 32), (24, 16 * 2048), (28, 64u32)] {
            let at = 256 * BLOCK + field;
            bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
        let disc = open(memory(bytes));
        let mut got = [0u8; 128];
        let size = unsafe { udfread_get_volume_set_id(disc.0, got.as_mut_ptr().cast(), 128) };
        assert_eq!((size, got), (128, [0xAA; 128]), "{numbers:?}");
        let name = unsafe { CStr::from_ptr(udfread_get_volume_id(disc.0)) };
        assert_eq!(name, c"MY_CD");
        disc.close();
    }
}

// The image has one partition, number 0.
#[test]
fn a_partition_is_chosen_before_the_open() {
    for (partition, opens) in [(-1, 0), (-2, 0), (0, 0), (1, -1), (70_000, -1)] {
        let mut mem = memory(image().0);
        let udf = quiet();
        assert_eq!(unsafe { udfread_select_partition(udf, partition) }, 0);
        assert_eq!(
            unsafe { udfread_open_input(udf, (&raw mut *mem).cast()) },
            opens,
            "{partition}"
        );
        let after = if opens == 0 { -1 } else { 0 };
        assert_eq!(unsafe { udfread_select_partition(udf, -1) }, after);
        assert_eq!(unsafe { udfread_select_partition(udf, -3) }, -1);
        unsafe { udfread_close(udf) };
        // An input that did not open stays the program's.
        assert_eq!(mem.closed, usize::from(opens == 0));
    }
}

#[test]
fn an_input_needs_only_its_read_function() {
    let mut mem = memory(image().0);
    (mem.input.close, mem.input.size) = (None, None);
    let disc = open(mem);
    assert!(!disc.dir("/").is_null());
    let mut mem = disc.close();
    mem.input.read = None;
    let udf = quiet();
    assert_eq!(
        unsafe { udfread_open_input(udf, (&raw mut *mem).cast()) },
        -1
    );
    unsafe { udfread_close(udf) };
}

// A function with one fixed argument in place of the `...` is called in the same way on these.
#[cfg(all(unix, target_arch = "x86_64"))]
#[test]
fn messages_go_to_the_program_as_it_asks() {
    // The program's function, called as C calls it: with what follows the format.
    unsafe extern "C" fn keep(
        ctx: *mut c_void,
        _format: *const c_char,
        text: *const c_char,
    ) -> c_int {
        let text = unsafe { CStr::from_ptr(text) }.to_str().expect("text");
        unsafe { &mut *ctx.cast::<Vec<String>>() }.push(text.to_string());
        0
    }
    type Fixed = unsafe extern "C" fn(*mut c_void, *const c_char, *const c_char) -> c_int;
    // SAFETY: on this platform a variadic call passes three pointers as a plain call does.
    let logger = unsafe { std::mem::transmute::<Fixed, Logger>(keep) };
    let mut lines: Vec<String> = Vec::new();
    let ctx: *mut c_void = (&raw mut lines).cast();
    let udf = udfread_init();
    assert_eq!(unsafe { udfread_set_log(udf, ctx, Some(logger)) }, 0);
    assert_eq!(unsafe { udfread_set_log_level(udf, log::INFO) }, 0);
    let mut mem = memory(image().0);
    assert_eq!(
        unsafe { udfread_open_input(udf, (&raw mut *mem).cast()) },
        0
    );
    assert_eq!(unsafe { udfread_set_log(udf, null_mut(), None) }, -1);
    unsafe { udfread_file_open(udf, c"/Sub/link".as_ptr()) };
    unsafe { udfread_set_log_level(udf, log::NONE) };
    unsafe { udfread_file_open(udf, c"/Sub/link".as_ptr()) };
    unsafe { udfread_close(udf) };
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(lines[0].starts_with("libudfread 1.3.0"));
    assert!(lines[1].starts_with("udfread LOG  : ") && lines[1].ends_with('\n'));
    assert!(lines[2].starts_with("udfread ERROR: "));
}

// Run again by itself below, as a program that sets nothing.
#[test]
fn an_error_is_printed_to_stderr_unless_the_program_wants_none() {
    const CHILD: &str = "FREEMKV_TEST_UDFREAD_CHILD";
    if let Some(level) = std::env::var_os(CHILD) {
        let udf = udfread_init();
        if level == "none" {
            unsafe { udfread_set_log_level(udf, log::NONE) };
        }
        unsafe { udfread_open(udf, c"/no/such/image.iso".as_ptr()) };
        unsafe { udfread_close(udf) };
        return;
    }
    for (level, prints) in [("default", true), ("none", false)] {
        let child = std::process::Command::new(std::env::current_exe().expect("this test"))
            .args(["an_error_is_printed_to_stderr", "--nocapture"])
            .env(CHILD, level)
            .env_remove("UDFREAD_LOG")
            .env_remove("UDFREAD_TRACE")
            .env_remove("UDFREAD_LOG_FILE")
            .output()
            .expect("run");
        assert!(child.status.success());
        let text = String::from_utf8_lossy(&child.stderr);
        assert_eq!(text.contains("udfread ERROR: "), prints, "{text}");
        assert!(!text.contains("udfread LOG"), "{text}");
    }
}

#[test]
fn the_level_is_one_of_four() {
    let udf = quiet();
    for (level, answer) in [(-1, -1), (4, -1), (0, 0), (3, 0), (0, 0)] {
        assert_eq!(unsafe { udfread_set_log_level(udf, level) }, answer);
    }
    unsafe { udfread_close(udf) };
}

#[test]
fn the_version_is_the_one_of_the_header() {
    let (mut major, mut minor, mut micro) = (0, 0, 0);
    unsafe { udfread_get_version(&mut major, &mut minor, &mut micro) };
    assert_eq!([major, minor, micro], VERSION);
    unsafe { udfread_get_version(null_mut(), null_mut(), null_mut()) };
    let header = include_str!("../include/udfread/udfread-version.h");
    assert!(header.contains(&format!("\"{major}.{minor}.{micro}\"")));
}

#[test]
fn files_of_one_image_read_at_the_same_time() {
    let (bytes, big) = image();
    let disc = open(memory(bytes));
    let udf = disc.0 as usize;
    std::thread::scope(|threads| {
        for _ in 0..4 {
            threads.spawn(|| {
                for _ in 0..50 {
                    let udf = udf as *mut Udfread;
                    let file = unsafe { udfread_file_open(udf, c"/BIG".as_ptr()) };
                    let (got, buf) = read(file, 20_000);
                    assert_eq!(got as usize, big.len());
                    assert!(buf[..big.len()] == big[..]);
                    unsafe { udfread_file_close(file) };
                }
            });
        }
    });
    disc.close();
}

#[test]
fn a_file_left_open_fails_once_the_image_is_closed() {
    let disc = open(memory(image().0));
    let file = disc.file("/BIG");
    disc.close();
    assert_eq!(read(file, 10).0, -1);
    unsafe { udfread_file_close(file) };
}

#[test]
fn null_gets_the_error_value() {
    unsafe {
        let name = c"/BIG".as_ptr();
        assert_eq!(udfread_select_partition(null_mut(), 0), -1);
        assert_eq!(udfread_set_log(null_mut(), null_mut(), None), -1);
        assert_eq!(udfread_set_log_level(null_mut(), 1), -1);
        assert_eq!(udfread_open(null_mut(), name), -1);
        assert_eq!(udfread_open_input(null_mut(), null_mut()), -1);
        udfread_close(null_mut());
        assert!(udfread_get_volume_id(null_mut()).is_null());
        assert_eq!(udfread_get_volume_set_id(null_mut(), null_mut(), 1), 0);
        assert!(udfread_opendir(null_mut(), name).is_null());
        assert!(udfread_opendir_at(null_mut(), name).is_null());
        assert!(udfread_readdir(null_mut(), null_mut()).is_null());
        udfread_rewinddir(null_mut());
        udfread_closedir(null_mut());
        assert!(udfread_file_open(null_mut(), name).is_null());
        assert!(udfread_file_openat(null_mut(), name).is_null());
        udfread_file_close(null_mut());
        assert_eq!(udfread_file_size(null_mut()), -1);
        assert_eq!(udfread_file_lba(null_mut(), 0), 0);
        assert_eq!(udfread_file_tell(null_mut()), -1);
        assert_eq!(udfread_file_seek(null_mut(), 0, 0), -1);
        let mut buf = [0u8; BLOCK];
        assert_eq!(
            udfread_read_blocks(null_mut(), buf.as_mut_ptr().cast(), 0, 1, 0),
            0
        );
        assert_eq!(
            udfread_file_read(null_mut(), buf.as_mut_ptr().cast(), 1),
            -1
        );
        let udf = quiet();
        assert_eq!(udfread_open(udf, null()), -1);
        assert_eq!(udfread_open_input(udf, null_mut()), -1);
        assert!(udfread_opendir(udf, name).is_null());
        assert!(udfread_file_open(udf, name).is_null());
        udfread_close(udf);
    }
    let disc = open(memory(image().0));
    let (file, dir) = (disc.file("/BIG"), disc.dir("/"));
    unsafe {
        assert!(udfread_opendir(disc.0, null()).is_null());
        assert!(udfread_file_open(disc.0, null()).is_null());
        assert!(udfread_opendir_at(dir, null()).is_null());
        assert!(udfread_file_openat(dir, null()).is_null());
        assert!(udfread_readdir(dir, null_mut()).is_null());
        assert_eq!(udfread_read_blocks(file, null_mut(), 0, 1, 0), 0);
        assert_eq!(udfread_file_read(file, null_mut(), 1), -1);
        udfread_file_close(file);
        udfread_closedir(dir);
    }
    disc.close();
}

// A name past U+FFFF is six bytes, as for libudfread, and not the four of UTF-8. A zero and U+07FF
// are two.
#[test]
fn names_are_in_modified_utf8() {
    assert_eq!(
        disc::mutf8("a\u{e9}\u{20ac}").as_bytes(),
        "a\u{e9}\u{20ac}".as_bytes()
    );
    let pair = [0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80];
    assert_eq!(disc::mutf8("\u{1f600}").as_bytes(), pair);
    assert_eq!(
        disc::mutf8("\0\u{7ff}").as_bytes(),
        [0xC0, 0x80, 0xDF, 0xBF]
    );
}

#[test]
fn a_name_with_blanks_and_control_characters_is_as_on_the_disc() {
    let file = file_with(" a\tb \0", 20, 500, b"here".to_vec(), false);
    let mut disc = volume(&dir("", 10, vec![file], vec![]));
    let mut bytes = vec![0; SECTORS * BLOCK];
    disc.read_sectors(0, &mut bytes, true).expect("image");
    let disc = open(memory(bytes));
    let root = disc.dir("/");
    let mut entry = Dirent {
        kind: 0,
        name: null(),
    };
    assert!(!unsafe { udfread_readdir(root, &mut entry) }.is_null());
    let name = unsafe { CStr::from_ptr(entry.name) };
    assert_eq!(name.to_bytes(), b" a\tb \xC0\x80");
    let file = unsafe { udfread_file_openat(root, name.as_ptr()) };
    assert_eq!(read(file, 4), (4, b"here".to_vec()));
    unsafe { udfread_file_close(file) };
    unsafe { udfread_closedir(root) };
    disc.close();
}
