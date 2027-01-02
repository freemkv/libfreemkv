//! The image of a folder. These tests read it with this crate's own parser, which cannot find a
//! mistake that the writer shares with it: `write_and_mount_externally` asks the operating system.

use super::*;
use crate as udf;
use crate::bytes::{le16, le32};
use crate::testlog::{CapturedEvent, capture};
use std::io::{Seek, Write};

const CLIP: &str = "/BDMV/STREAM/00000.m2ts";

// A folder that goes when it is dropped.
struct Scratch(tempfile::TempDir);

impl Scratch {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn file(&self, rel: &str, bytes: &[u8]) {
        let p = self.path().join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, bytes).unwrap();
    }

    fn open(&self) -> Opened {
        Opened::of(DirImage::open(self.path()).unwrap())
    }
}

// An image, with the file system that the production parser finds on it.
struct Opened {
    img: DirImage,
    fs: udf::UdfFs,
}

impl Opened {
    fn of(mut img: DirImage) -> Self {
        let fs = udf::read_filesystem(&mut img).expect("the image mounts");
        Self { img, fs }
    }

    fn extents(&mut self, path: &str) -> Vec<(u32, u32)> {
        self.fs.file_extents(&mut self.img, path).unwrap()
    }

    fn start(&mut self, path: &str) -> u32 {
        self.fs.file_start_lba(&mut self.img, path).unwrap()
    }

    // `count` sectors, read over other bytes.
    fn read(&mut self, lba: u32, count: usize) -> Result<Vec<u8>> {
        let mut buf = vec![0xEE; count * SECTOR];
        let n = SectorRead::read_sectors(&mut self.img, lba, &mut buf, false)
            .map_err(crate::error::of_read)?;
        assert_eq!(n, buf.len());
        Ok(buf)
    }

    fn is_blank(&mut self, lba: u32) -> bool {
        self.read(lba, 1).unwrap().iter().all(|&b| b == 0)
    }

    // All of the first extent of the title stream.
    fn read_clip(&mut self) -> Result<Vec<u8>> {
        let (lba, sectors) = self.extents(CLIP)[0];
        self.read(lba, sectors as usize)
    }
}

// Bytes that are others at each place, so that a read from the wrong one shows.
fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u32).wrapping_mul(31).wrapping_add(seed as u32) as u8)
        .collect()
}

// A small Blu-ray folder.
fn bdmv_scratch() -> Scratch {
    let s = Scratch::new();
    s.file("BDMV/index.bdmv", &pattern(1, 100));
    s.file("BDMV/PLAYLIST/00000.mpls", &pattern(3, 300));
    s.file("BDMV/CLIPINF/00000.clpi", &pattern(5, 700));
    s.file(&CLIP[1..], &pattern(7, 5000));
    s
}

// A DVD folder: these files of VIDEO_TS, and a VIDEO_TS.IFO that states nothing.
fn dvd(files: &[(&str, &[u8])]) -> Scratch {
    let s = Scratch::new();
    s.file("VIDEO_TS/VIDEO_TS.IFO", &[0; SECTOR]);
    for (name, bytes) in files {
        s.file(&format!("VIDEO_TS/{name}"), bytes);
    }
    s
}

// The IFO of a title set of `len` bytes, which says how many sectors past it the menu and the
// title VOBs are.
fn vts_ifo(len: usize, menu: u32, title: u32) -> Vec<u8> {
    let mut v = vec![0u8; len];
    v[..12].copy_from_slice(b"DVDVIDEO-VTS");
    v[0xC0..0xC4].copy_from_slice(&menu.to_be_bytes());
    v[0xC4..0xC8].copy_from_slice(&title.to_be_bytes());
    v
}

// An IFO of one sector with its title VOBs behind it, whose title set ends `last` sectors past it.
fn sized_ifo(last: u32) -> Vec<u8> {
    let mut v = vts_ifo(SECTOR, 0, 1);
    v[0x0C..0x10].copy_from_slice(&last.to_be_bytes());
    v
}

// Sectors from `VTS_01_0.IFO` to `VIDEO_TS/<name>`.
fn past_ifo(disc: &mut Opened, name: &str) -> u32 {
    disc.start(&format!("/VIDEO_TS/{name}")) - disc.start("/VIDEO_TS/VTS_01_0.IFO")
}

fn warnings<'a>(events: &'a [CapturedEvent], path: &str) -> Vec<&'a CapturedEvent> {
    let warned = |e: &&CapturedEvent| {
        e.level == tracing::Level::WARN && e.field("path").is_some_and(|p| p.ends_with(path))
    };
    events.iter().filter(warned).collect()
}

#[test]
fn production_parser_reads_the_synthesized_tree() {
    let s = bdmv_scratch();
    let mut disc = s.open();
    for folder in ["/BDMV", "/BDMV/PLAYLIST", "/BDMV/CLIPINF"] {
        assert!(disc.fs.find_dir(folder).is_some(), "{folder}");
    }
    let stream = disc.fs.find_dir("/BDMV/STREAM").expect("the folder");
    assert_eq!(stream.entries.len(), 1);
    assert_eq!(stream.entries[0].name, "00000.m2ts");
    assert_eq!(stream.entries[0].size, 5000);
    for (path, bytes) in [
        ("/BDMV/index.bdmv", pattern(1, 100)),
        (CLIP, pattern(7, 5000)),
    ] {
        assert_eq!(disc.fs.read_file(&mut disc.img, path).unwrap(), bytes);
    }
}

// A title is read by its extents: absolute, in the image, and as long as the file.
#[test]
fn file_extents_are_absolute_and_readable() {
    let s = bdmv_scratch();
    let mut disc = s.open();
    let extents = disc.extents(CLIP);
    assert_eq!(extents.len(), 1);
    let (lba, sectors) = extents[0];
    assert_eq!(sectors, 3);
    assert!(lba > 0 && lba + sectors <= disc.img.capacity_sectors());
    assert_eq!(disc.start(CLIP), lba);
    let clip = disc.read_clip().unwrap();
    assert_eq!(clip[..5000], pattern(7, 5000));
    assert!(clip[5000..].iter().all(|&b| b == 0), "the rest is zeros");
}

// A file longer than one descriptor can state has two extents, and each reads its own bytes: at its
// start, one sector in, and across the border.
#[test]
fn a_multi_extent_file_reads_each_extents_own_bytes() {
    let s = bdmv_scratch();
    let ad = super::layout::MAX_AD_BYTES;
    let size = ad + 3 * SECTOR as u64;
    let mut f = std::fs::File::create(s.path().join(&CLIP[1..])).unwrap();
    f.set_len(size).unwrap();
    let sector = SECTOR as u64;
    for (at, b) in [
        (0, 0xA1),
        (ad - sector, 0xB2),
        (ad, 0xC3),
        (ad + sector, 0xD4),
    ] {
        f.seek(SeekFrom::Start(at)).unwrap();
        f.write_all(&[b]).unwrap();
    }
    drop(f);

    let mut disc = s.open();
    let stream = disc.fs.find_dir("/BDMV/STREAM").unwrap();
    assert_eq!(stream.entries[0].size, size);
    let extents = disc.extents(CLIP);
    let [(first, sectors), (second, rest)] = extents[..] else {
        panic!("{extents:?}");
    };
    assert_eq!(second, first + sectors);
    assert_eq!(u64::from(sectors + rest), size / sector);
    for (lba, want) in [
        (first, &[0xA1][..]),
        (second, &[0xC3][..]),
        (second + 1, &[0xD4][..]),
        (second - 1, &[0xB2, 0xC3, 0xD4][..]),
    ] {
        let got = disc.read(lba, want.len()).unwrap();
        let heads: Vec<u8> = got.iter().step_by(SECTOR).copied().collect();
        assert_eq!(heads, want, "{lba}");
    }
}

// The image of a folder that did not change is the same, byte for byte.
#[test]
fn the_same_folder_synthesizes_the_same_image() {
    let s = bdmv_scratch();
    let (mut a, mut b) = (s.open(), s.open());
    let all = a.img.capacity_sectors() as usize;
    assert!(a.read(0, all).unwrap() == b.read(0, all).unwrap());
}

// A folder whose list takes several sectors. Read from the last file to the first, more of them
// than handles are kept open.
#[test]
fn a_directory_spanning_many_blocks_reads_back_whole() {
    const N: usize = 200;
    let s = Scratch::new();
    let name = |i: usize| format!("BDMV/STREAM/{i:05}.m2ts");
    for i in 0..N {
        s.file(&name(i), &pattern(i as u8, 1000 + i));
    }
    let mut disc = s.open();
    let stream = disc.fs.find_dir("/BDMV/STREAM").unwrap();
    assert_eq!(stream.entries.len(), N);
    assert!(stream.size > SECTOR as u64);
    for i in (0..N).rev() {
        let path = format!("/{}", name(i));
        let got = disc.fs.read_file(&mut disc.img, &path).unwrap();
        assert_eq!(got, pattern(i as u8, 1000 + i), "{path}");
    }
}

// What makes no image: a 3D folder (its .ssif shares sectors with other files), no disc folder,
// and a DVD whose IFOs put its files where they cannot be.
#[test]
fn a_folder_that_makes_no_image_is_refused() {
    let refused = |s: &Scratch, is: fn(&Error) -> bool, names: &str| {
        let err = DirImage::open(s.path()).unwrap_err();
        assert!(is(&err) && err.to_string().contains(names), "{err:?}");
    };
    let s = bdmv_scratch();
    s.file("BDMV/STREAM/SSIF/00000.ssif", b"3D");
    refused(&s, |e| matches!(e, Error::DirImageSsifUnsupported), "");
    let s = Scratch::new();
    s.file("readme.txt", b"not a disc");
    refused(&s, |e| matches!(e, Error::DirImageUnsupportedTree), "");

    let vob = ("VTS_01_1.VOB", &[1; SECTOR][..]);
    let set = |ifo: &[u8]| dvd(&[("VTS_01_0.IFO", ifo), vob]);
    let misplaced = |e: &Error| matches!(e, Error::DirImagePlacement { .. });
    // The title VOB inside the IFO, an IFO that is too short, and 200 GB of nothing.
    refused(&set(&vts_ifo(2 * SECTOR, 0, 1)), misplaced, "VTS_01_1.VOB");
    refused(&set(&[0; 8]), misplaced, "VTS_01_0.IFO");
    let far = set(&vts_ifo(SECTOR, 0, 100_000_000));
    refused(&far, |e| matches!(e, Error::DirImageTooLarge), "");
    // Two IFOs of one title set.
    let ifo = vts_ifo(SECTOR, 0, 0);
    let twice = dvd(&[("VTS_01_0.IFO", &ifo), ("VTS_1_0.IFO", &ifo)]);
    refused(&twice, |e| matches!(e, Error::NameCollision { .. }), "");
}

// A tree with more metadata than is kept in memory.
#[test]
fn an_oversized_metadata_footprint_is_refused_at_plan_time() {
    let s = bdmv_scratch();
    for dir in ["BDMV/STREAM", "BDMV/CLIPINF"] {
        for i in 0..17_000 {
            s.file(&format!("{dir}/{i:05}"), b"");
        }
    }
    let err = DirImage::open(s.path()).unwrap_err();
    assert!(matches!(err, Error::DirImageTooLarge), "{err:?}");
}

// A folder whose list is longer than the reader takes.
#[test]
fn an_over_wide_directory_is_refused_at_plan_time() {
    let s = bdmv_scratch();
    for i in 0..24_000 {
        s.file(&format!("BDMV/STREAM/{i:05}"), b"");
    }
    let err = DirImage::open(s.path()).unwrap_err();
    assert!(matches!(err, Error::DirImageFanout { .. }), "{err:?}");
    assert!(err.to_string().contains("/BDMV/STREAM"), "{err}");
}

// A link is left out, and its name does not collide with a file's: the reader trims the space.
#[cfg(unix)]
#[test]
fn a_link_is_omitted_from_the_image() {
    for target in ["nothing", "PLAYLIST"] {
        let s = bdmv_scratch();
        s.file("BDMV/STREAM/A.M2TS", b"x");
        let link = s.path().join("BDMV/STREAM/ A.M2TS");
        std::os::unix::fs::symlink(s.path().join("BDMV").join(target), link).unwrap();
        let disc = s.open();
        let stream = disc.fs.find_dir("/BDMV/STREAM").unwrap();
        let named = stream.entries.iter().filter(|e| e.name == "A.M2TS");
        assert_eq!(named.count(), 1, "{target}");
    }
}

// The menu and title VOBs are where the IFO says, and the continuations of a title VOB behind it
// without a gap: cells are addressed across them.
#[test]
fn vobs_lie_where_the_ifo_says() {
    let (menu, title) = (pattern(9, 3 * SECTOR), pattern(11, 4 * SECTOR));
    let s = dvd(&[
        ("VTS_01_0.IFO", &vts_ifo(2 * SECTOR, 4, 9)),
        ("VTS_01_0.VOB", &menu),
        ("VTS_01_1.VOB", &title),
        ("VTS_01_2.VOB", &[2; 2 * SECTOR]),
        ("VTS_01_3.VOB", &[3; SECTOR]),
    ]);
    let mut disc = s.open();
    let parts = ["0", "1", "2", "3"].map(|n| past_ifo(&mut disc, &format!("VTS_01_{n}.VOB")));
    assert_eq!(parts, [4, 9, 13, 15]);
    let vob = disc.start("/VIDEO_TS/VTS_01_1.VOB");
    assert_eq!(disc.read(vob, 1).unwrap(), title[..SECTOR]);

    let mut vmg = vec![0u8; SECTOR];
    vmg[..12].copy_from_slice(b"DVDVIDEO-VMG");
    vmg[0xC3] = 5;
    let mut disc = dvd(&[("VIDEO_TS.IFO", &vmg), ("VIDEO_TS.VOB", &menu)]).open();
    let ifo = disc.start("/VIDEO_TS/VIDEO_TS.IFO");
    assert_eq!(disc.start("/VIDEO_TS/VIDEO_TS.VOB"), ifo + 5);
}

// A file in a folder of VIDEO_TS has its data in the image too.
#[test]
fn a_file_below_video_ts_is_placed_not_just_declared() {
    let notes = pattern(7, SECTOR);
    let s = dvd(&[
        ("VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 2)),
        ("VTS_01_1.VOB", &[1; SECTOR]),
        ("EXTRA/notes.bin", &notes),
    ]);
    let mut disc = s.open();
    let got = disc
        .fs
        .read_file(&mut disc.img, "/VIDEO_TS/EXTRA/notes.bin");
    assert_eq!(got.unwrap(), notes);
}

// The part of the title VOB that is missing leaves a hole as long as a part may be, and the set
// behind it is not moved.
#[test]
fn a_missing_title_vob_part_leaves_a_hole() {
    const PART: u32 = 524_288;
    let ifo = vts_ifo(SECTOR, 0, 1);
    let s = dvd(&[
        ("VTS_01_0.IFO", &ifo),
        ("VTS_01_1.VOB", &[1; 3 * SECTOR]),
        ("VTS_01_3.VOB", &[3; SECTOR]),
        ("VTS_02_0.IFO", &ifo),
        ("VTS_02_1.VOB", &[5; SECTOR]),
    ]);
    let mut disc = s.open();
    assert_eq!(past_ifo(&mut disc, "VTS_01_1.VOB"), 1);
    assert_eq!(past_ifo(&mut disc, "VTS_01_3.VOB"), 1 + 3 + PART + 1);
    let first = disc.start("/VIDEO_TS/VTS_01_1.VOB");
    assert!(disc.is_blank(first + 3));
    let second = disc.start("/VIDEO_TS/VTS_02_0.IFO");
    assert_eq!(disc.start("/VIDEO_TS/VTS_02_1.VOB"), second + 1);

    // Without the first part, nothing is where the IFO points.
    let mut disc = dvd(&[("VTS_01_0.IFO", &ifo), ("VTS_01_2.VOB", &[2; SECTOR])]).open();
    let lba = disc.start("/VIDEO_TS/VTS_01_0.IFO");
    assert!(disc.is_blank(lba + 1));
}

// An IFO that is blank or empty: its backup says where the VOBs are. An empty file has no sector,
// so they are measured from the file before it.
#[test]
fn a_damaged_ifo_places_vobs_by_its_backup() {
    for ifo in [&[0; SECTOR][..], &[][..]] {
        let s = dvd(&[
            ("VTS_01_0.IFO", ifo),
            ("VTS_01_0.BUP", &vts_ifo(SECTOR, 0, 64)),
            ("VTS_01_1.VOB", &[1; SECTOR]),
        ]);
        let mut disc = s.open();
        let vmg = disc.start("/VIDEO_TS/VIDEO_TS.IFO");
        let vob = disc.start("/VIDEO_TS/VTS_01_1.VOB");
        assert_eq!(vob, vmg + 1 + 64, "IFO of {} bytes", ifo.len());
    }
}

#[test]
fn a_wild_title_offset_does_not_refuse_a_folder_missing_its_first_vob_part() {
    dvd(&[
        ("VTS_01_0.IFO", &vts_ifo(SECTOR, 0, u32::MAX)),
        ("VTS_01_2.VOB", &[2; SECTOR]),
    ])
    .open();
}

// What is behind a title set stays where the set's end puts it: a hole where VOBs are missing,
// with a warning, and none where the disc only pads before the backup. An end that cannot be is
// passed over.
#[test]
fn a_title_set_ends_where_its_ifo_says() {
    for (last, vob, bup, at, warned) in [
        (99, 3, true, 99, 1),
        (99, 3, false, 99, 1),
        (99, 0, true, 99, 1),
        (17, 8, true, 17, 0),
        (9, 8, true, 9, 0),
        (u32::MAX, 1, true, 2, 0),
        (100_000_000, 1, true, 2, 0),
    ] {
        let case = format!("end {last}, {vob} sectors, backup {bup}");
        let ifo = sized_ifo(last);
        let s = dvd(&[
            ("VTS_01_0.IFO", &ifo),
            ("VTS_02_0.IFO", &vts_ifo(SECTOR, 0, 1)),
            ("VTS_02_1.VOB", &[5; SECTOR]),
        ]);
        if vob > 0 {
            s.file("VIDEO_TS/VTS_01_1.VOB", &vec![1; vob * SECTOR]);
        }
        if bup {
            s.file("VIDEO_TS/VTS_01_0.BUP", &ifo);
        }
        let (mut disc, events) = capture(|| s.open());
        let next = if bup { "VTS_01_0.BUP" } else { "VTS_02_0.IFO" };
        assert_eq!(past_ifo(&mut disc, next), at, "{case}");
        if at == 99 {
            let ifo = disc.start("/VIDEO_TS/VTS_01_0.IFO");
            assert!(disc.is_blank(ifo + 4), "{case}");
        }
        let short = (events.iter())
            .filter(|e| e.level == tracing::Level::WARN)
            .filter(|e| e.message().contains("shorter than its IFO"));
        assert_eq!(short.count(), warned, "{case}: {events:?}");
    }
}

// A title set whose first VOB part was cut to `first` of 100 sectors. The second may have a
// navigation pack in sector `nav` that says where it is.
fn cut_part_set(nav: Option<usize>, first: usize) -> Scratch {
    let mut second = pattern(2, 100 * SECTOR);
    if let Some(at) = nav {
        let pack = &mut second[at * SECTOR..][..SECTOR];
        pack[..4].copy_from_slice(&[0, 0, 1, 0xBA]);
        pack[0x400..0x404].copy_from_slice(&[0, 0, 1, 0xBF]);
        pack[0x406] = 0x01;
        pack[0x40B..0x40F].copy_from_slice(&(100 + at as u32).to_be_bytes());
    }
    let ifo = sized_ifo(201);
    dvd(&[
        ("VTS_01_0.IFO", &ifo),
        ("VTS_01_1.VOB", &vec![1; first * SECTOR]),
        ("VTS_01_2.VOB", &second),
        ("VTS_01_0.BUP", &ifo),
    ])
}

// The cut of 20 sectors is short enough to be padding. Without a pack the second part is not
// moved, and the log names it.
#[test]
fn a_cut_vob_part_does_not_move_the_next_one() {
    for (nav, first, at) in [
        (Some(5), 3, 101),
        (Some(5), 80, 101),
        (Some(70), 3, 101),
        (None, 3, 4),
    ] {
        let s = cut_part_set(nav, first);
        let (mut disc, events) = capture(|| s.open());
        assert_eq!(past_ifo(&mut disc, "VTS_01_2.VOB"), at, "{nav:?}, {first}");
        if nav.is_none() {
            let named = warnings(&events, "/VTS_01_2.VOB");
            assert_eq!(named.len(), 1, "{events:?}");
        } else {
            let ifo = disc.start("/VIDEO_TS/VTS_01_0.IFO");
            assert!(disc.is_blank(ifo + 90), "the cut reads as zeros");
            assert_eq!(past_ifo(&mut disc, "VTS_01_0.BUP"), 201);
        }
    }
}

// Every sector of a read is written: the same bytes come back whatever the buffer held. A read may
// start in the image and end behind it, not start behind it.
#[test]
fn a_read_writes_every_sector_whatever_the_buffer_held() {
    let vob = pattern(9, 3 * SECTOR + 100);
    let s = dvd(&[
        ("VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 64)),
        ("VTS_01_1.VOB", &vob),
    ]);
    let mut disc = s.open();
    let cap = disc.img.capacity_sectors();
    let whole = disc.read(0, cap as usize).unwrap();
    let mut zeroed = vec![0; whole.len()];
    SectorRead::read_sectors(&mut disc.img, 0, &mut zeroed, false).unwrap();
    assert!(whole == zeroed);
    let tail = disc.read(cap - 2, 6).unwrap();
    assert!(tail[..2 * SECTOR] == whole[(cap as usize - 2) * SECTOR..]);
    assert!(tail[2 * SECTOR..].iter().all(|&b| b == 0));
    assert!(disc.read(cap, 1).is_err());
    assert!(disc.read(cap + 10, 2).is_err());

    let at = disc.start("/VIDEO_TS/VTS_01_1.VOB");
    assert_eq!(past_ifo(&mut disc, "VTS_01_1.VOB"), 64);
    let last = disc.read(at + 3, 1).unwrap();
    assert_eq!(last[..100], vob[3 * SECTOR..]);
    assert!(last[100..].iter().all(|&b| b == 0));
    assert!(disc.is_blank(at - 10), "between the files");
}

// A read at the top of the sector numbers does not start again at sector 0: what it cannot address
// is zeros. Sector 16 holds the volume recognition sequence.
#[test]
fn a_read_that_would_wrap_the_lba_space_zero_fills_its_rest() {
    let s = bdmv_scratch();
    let mut disc = s.open();
    assert!(!disc.is_blank(16));
    disc.img.total_sectors = u32::MAX;
    let got = disc.read(u32::MAX - 1, 20).unwrap();
    assert!(got.iter().all(|&b| b == 0));
}

// A read long enough for the system to be asked to read ahead, and the one after it.
#[test]
fn a_large_read_with_readahead_returns_the_files_bytes() {
    let s = bdmv_scratch();
    let big = pattern(4, 2 * PREFETCH_MIN_BYTES + 3000);
    s.file(&CLIP[1..], &big);
    let mut disc = s.open();
    let (lba, sectors) = disc.extents(CLIP)[0];
    let first = (PREFETCH_MIN_BYTES / SECTOR) as u32 + 1;
    let mut got = disc.read(lba, first as usize).unwrap();
    got.extend(disc.read(lba + first, (sectors - first) as usize).unwrap());
    assert!(got[..big.len()] == big[..]);
    assert!(got[big.len()..].iter().all(|&b| b == 0));
}

// The path of a file of the folder, and a handle that writes it.
fn backing(s: &Scratch, disc_path: &str) -> (PathBuf, std::fs::File) {
    let path = s.path().join(&disc_path[1..]);
    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    (path, f)
}

// A file that got shorter is an error, and not zeros: before its first read or after it.
#[test]
fn a_file_truncated_after_planning_is_reported_as_changed() {
    for read_first in [false, true] {
        let s = bdmv_scratch();
        let mut disc = s.open();
        if read_first {
            disc.read_clip().unwrap();
        }
        backing(&s, CLIP).1.set_len(16).unwrap();
        let got = disc.read_clip();
        assert!(
            matches!(got, Err(Error::DirImageFileChanged { .. })),
            "{got:?}"
        );
    }
}

// An IFO that was written again may place other VOBs, so its time counts beside its length.
#[test]
fn an_ifo_rewritten_at_the_same_length_fails_but_a_touched_vob_does_not() {
    const IFO: &str = "/VIDEO_TS/VTS_01_0.IFO";
    const VOB: &str = "/VIDEO_TS/VTS_01_1.VOB";
    let s = dvd(&[
        ("VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1)),
        ("VTS_01_1.VOB", &[1; SECTOR]),
    ]);
    let mut disc = s.open();
    let (ifo, vob) = (disc.start(IFO), disc.start(VOB));
    for path in [IFO, VOB] {
        let (_, f) = backing(&s, path);
        let later = f.metadata().unwrap().modified().unwrap() + std::time::Duration::from_secs(60);
        f.set_modified(later).unwrap();
    }
    disc.read(vob, 1).expect("only its length counts");
    let got = disc.read(ifo, 1);
    assert!(
        matches!(got, Err(Error::DirImageFileChanged { .. })),
        "{got:?}"
    );
}

#[test]
fn a_file_removed_after_planning_names_the_file() {
    let s = bdmv_scratch();
    let mut disc = s.open();
    std::fs::remove_file(s.path().join(&CLIP[1..])).unwrap();
    let err = disc.read_clip().unwrap_err();
    assert!(matches!(err, Error::DirImageFileChanged { .. }), "{err:?}");
    assert!(err.to_string().contains("00000.m2ts"), "{err}");
}

// An unplugged or unmounted folder is a lost source, not one changed file; its mount point may
// stay behind, empty.
#[test]
fn a_folder_that_is_gone_is_an_io_error() {
    for emptied in [false, true] {
        let s = bdmv_scratch();
        let mut disc = s.open();
        std::fs::remove_dir_all(s.path()).unwrap();
        if emptied {
            std::fs::create_dir(s.path()).unwrap();
        }
        let got = disc.read_clip();
        assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
    }
}

// A file that is there and cannot be opened (a link to itself, or one without permission) is a
// failed read, and is named in the log once.
#[cfg(unix)]
#[test]
fn a_file_that_cannot_be_opened_is_an_io_error() {
    use std::os::unix::fs::PermissionsExt;
    for denied in [false, true] {
        let s = bdmv_scratch();
        let mut disc = s.open();
        let (path, f) = backing(&s, CLIP);
        if denied {
            f.set_permissions(std::fs::Permissions::from_mode(0o000))
                .unwrap();
            if std::fs::File::open(&path).is_ok() {
                continue; // the superuser may open it
            }
        } else {
            std::fs::remove_file(&path).unwrap();
            std::os::unix::fs::symlink(&path, &path).unwrap();
        }
        let (got, events) = capture(|| [(); 2].map(|()| disc.read_clip()));
        for r in got {
            assert!(matches!(r, Err(Error::Read(_))), "{r:?}");
        }
        assert_eq!(warnings(&events, CLIP).len(), 1, "{events:?}");
    }
}

// A file that opens and then fails to read is named in the log once too.
#[test]
fn a_failed_read_names_the_file_once() {
    let s = bdmv_scratch();
    let mut disc = s.open();
    let clip = |f: &FileRef| f.disc_path == CLIP;
    let idx = disc.img.files.iter().position(clip).unwrap();
    // A handle that can only write, as if the image had opened it.
    disc.img.open.insert(0, (idx, backing(&s, CLIP).1));
    let (got, events) = capture(|| [(); 2].map(|()| disc.read_clip()));
    for r in got {
        assert!(matches!(r, Err(Error::Read(_))), "{r:?}");
    }
    assert_eq!(warnings(&events, CLIP).len(), 1, "{events:?}");
}

// An IFO that cannot be read is a failed read, not one that places its VOBs wrongly.
#[cfg(unix)]
#[test]
fn an_unreadable_ifo_is_an_io_error_not_placement() {
    use std::os::unix::fs::PermissionsExt;
    let s = dvd(&[("VTS_01_0.IFO", &[0; SECTOR])]);
    let (path, f) = backing(&s, "/VIDEO_TS/VTS_01_0.IFO");
    f.set_permissions(std::fs::Permissions::from_mode(0o000))
        .unwrap();
    if std::fs::File::open(&path).is_ok() {
        return; // the superuser may open it
    }
    let err = DirImage::open(s.path()).unwrap_err();
    assert!(matches!(err, Error::Read(_)), "{err:?}");
}

// UDF 3.2.1.1: the Unique IDs 1 to 15 are reserved, and the root has 0.
#[test]
fn synthesized_unique_ids_avoid_the_reserved_range() {
    fn collect(d: &layout::DirNode, ids: &mut Vec<u64>) {
        ids.push(d.unique_id);
        ids.extend(d.files.iter().map(|f| f.unique_id));
        d.dirs.iter().for_each(|d| collect(d, ids));
    }
    let plan = layout::plan(bdmv_scratch().path()).unwrap();
    let mut ids = Vec::new();
    collect(&plan.root, &mut ids);
    assert_eq!(ids.len(), 9);
    assert_eq!(ids[0], 0);
    assert!(
        ids[1..]
            .iter()
            .all(|id| (16..plan.next_unique_id).contains(id))
    );
    let distinct: std::collections::HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(distinct.len(), ids.len(), "{ids:?}");
}

// The volume is called as the folder is, as far as the field holds it: 15 units of UTF-16, where
// an emoji or a space may be at the cut. `volume_id` says what the reader sees.
#[test]
fn the_volume_id_is_the_folders_name() {
    for (folder, opened, whole) in [
        ("MY_DISC", "", true),
        ("MY_MOVIE", "BDMV/..", true),
        ("Am\u{e9}lie (2001) Blu-ray \u{1F600}\u{1F600}", "", false),
        ("Film \u{1F600} x", "", false),
        ("Cr\u{e8}me br\u{fb}l\u{e9}e 1 x", "", false),
    ] {
        let s = Scratch::new();
        s.file(&format!("{folder}/BDMV/index.bdmv"), b"INDX0200");
        let path = s.path().join(folder).join(opened);
        let disc = Opened::of(DirImage::open(&path).unwrap());
        let id = &disc.fs.volume_id;
        assert_eq!(id, disc.img.volume_id());
        assert!(!id.is_empty() && folder.starts_with(id.as_str()), "{id}");
        assert!(!whole || id == folder, "{id}");
    }
}

// Each descriptor's tag, by this test's own reckoning: checksum, CRC, its length and the block,
// also for the entries of a folder whose list takes several sectors.
#[test]
fn every_assembled_descriptor_has_a_valid_tag() {
    let s = dvd(&[
        ("VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1)),
        ("VTS_01_1.VOB", &[1; SECTOR]),
    ]);
    for i in 0..150 {
        s.file(&format!("EXTRA/a_rather_long_file_name_{i:04}.bin"), b"x");
    }
    let img = DirImage::open(s.path()).unwrap();

    let check = |d: &[u8], len: usize, block: u32, what: &str| {
        let sum = d[..16].iter().fold(0u8, |a, b| a.wrapping_add(*b));
        assert_eq!(d[4], sum.wrapping_sub(d[4]), "{what}: checksum");
        assert_eq!(usize::from(le16(d, 10)), len - 16, "{what}: CRC length");
        let crc = d[16..len].iter().fold(0u16, |crc, &b| {
            (0..8).fold(crc ^ (u16::from(b) << 8), |c, _| {
                (c << 1) ^ if c & 0x8000 != 0 { 0x1021 } else { 0 }
            })
        });
        assert_eq!(le16(d, 8), crc, "{what}: CRC");
        assert_eq!(le32(d, 12), block, "{what}: location");
    };

    // The File Set Descriptor is at the start of the partition.
    let file_set = img.meta.iter().find(|(_, s)| le16(&s[..], 0) == 256);
    let part_start = *file_set.expect("a file set").0;
    let (mut folders, mut wide) = (0, false);
    for (&lba, sec) in &img.meta {
        let sec: &[u8] = &sec[..];
        let id = le16(sec, 0);
        let what = format!("tag {id} at {lba}");
        // Descriptors of the volume count from the start of the disc.
        if lba < part_start {
            if matches!(id, 1..=9) {
                check(sec, usize::from(le16(sec, 10)) + 16, lba, &what);
            }
            continue;
        }
        // A sector of a folder's list may start inside an entry, and is checked with its folder.
        let block = lba - part_start;
        match id {
            8 | 256 => check(sec, 512, block, &what),
            261 => check(sec, 176 + le32(sec, 172) as usize, block, &what),
            _ => continue,
        }
        if id != 261 || sec[27] != 4 {
            continue;
        }
        folders += 1;
        let (len, start) = ((le32(sec, 176) & 0x3FFF_FFFF) as usize, le32(sec, 180));
        wide |= len > SECTOR;
        let list: Vec<u8> = (start..)
            .take(len.div_ceil(SECTOR))
            .flat_map(|b| img.meta[&(part_start + b)].to_vec())
            .collect();
        let mut pos = 0;
        while pos < len {
            let entry = &list[pos..];
            assert_eq!(le16(entry, 0), 257);
            // The CRC covers the padding too (ECMA-167 4/14.4.9).
            let size = 38 + usize::from(le16(entry, 36)) + usize::from(entry[19]);
            let size = size.next_multiple_of(4);
            let block = start + (pos / SECTOR) as u32;
            check(entry, size, block, &format!("entry at byte {pos}"));
            pos += size;
        }
    }
    assert!(folders >= 3 && wide);
}

// The operating system mounts the image and reads the same bytes. Not run by default: it starts
// hdiutil.
#[test]
#[ignore = "external: shells out to hdiutil/mount"]
fn write_and_mount_externally() {
    let s = bdmv_scratch();
    let mut disc = s.open();
    // hdiutil goes by the extension, and knows no `.udf`.
    let out = s.path().join("image.iso");
    let all = disc.img.capacity_sectors() as usize;
    std::fs::write(&out, disc.read(0, all).unwrap()).unwrap();
    let hdiutil = |args: &[&str]| {
        let run = std::process::Command::new("hdiutil").args(args).output();
        run.expect("hdiutil must be runnable")
    };
    let image = out.to_str().unwrap();
    let attach = hdiutil(&["attach", "-nobrowse", "-readonly", "-noverify", image]);
    assert!(attach.status.success(), "the OS refused it: {attach:?}");
    let stdout = String::from_utf8_lossy(&attach.stdout).into_owned();
    let words: Vec<&str> = stdout.split_whitespace().collect();
    let mount = words.iter().find(|w| w.starts_with("/Volumes/"));
    let clip = mount.map(|m| std::fs::read(format!("{m}{CLIP}")));
    hdiutil(&["detach", words[0]]);
    assert_eq!(clip.expect("a mount point").unwrap(), pattern(7, 5000));
}

// The title VOBs of a real DVD folder: run it with FMKV_DVD_FOLDER=/path/to/folder and
// `-- --ignored --nocapture`.
#[test]
#[ignore = "diagnostic: needs FMKV_DVD_FOLDER pointing at a real VIDEO_TS tree"]
fn dvd_placement_invariant_on_a_real_folder() {
    let Ok(dir) = std::env::var("FMKV_DVD_FOLDER") else {
        return;
    };
    let Opened { mut img, fs } = Opened::of(DirImage::open(Path::new(&dir)).expect("open"));
    let mut misplaced = Vec::new();
    for n in 1..=99u32 {
        let ifo = format!("/VIDEO_TS/VTS_{n:02}_0.IFO");
        let vob = format!("/VIDEO_TS/VTS_{n:02}_1.VOB");
        let Ok(head) = fs.read_file_prefix(&mut img, &ifo, 0xC8) else {
            continue;
        };
        let (Ok(ifo), Ok(vob)) = (
            fs.file_start_lba(&mut img, &ifo),
            fs.file_start_lba(&mut img, &vob),
        ) else {
            continue;
        };
        let Some(title) = crate::bytes::be32_at(&head, 0xC4) else {
            continue;
        };
        let want = ifo + title;
        println!("VTS {n:02}: IFO {ifo}, VOB {vob}, by the IFO {want}");
        if want != vob {
            misplaced.push(n);
        }
    }
    assert!(misplaced.is_empty(), "{misplaced:?}");
}

// A name is trimmed when it is read. Such a VOB is found by its IFO, so it lies where that says.
#[test]
fn a_file_is_placed_by_the_name_that_it_reads_back_as() {
    for name in [" VTS_01_1.VOB", "VTS_01_1.VOB\u{1}"] {
        let s = dvd(&[
            ("VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 64)),
            (name, &[1; SECTOR]),
        ]);
        let mut disc = s.open();
        assert_eq!(past_ifo(&mut disc, "VTS_01_1.VOB"), 64, "{name:?}");
    }
}

// A second reader serves the sectors that the first one's file system names.
#[test]
fn a_folder_that_changed_does_not_open_again() {
    let s = bdmv_scratch();
    let img = DirImage::open(s.path()).expect("image");
    let again = img.reopen().expect("the same folder");
    assert_eq!(again.capacity_sectors(), img.capacity_sectors());
    s.file("Film.mkv", &[7; 5000]);
    assert!(img.reopen().is_none());
}

// The same folder as an image of UDF 2.50, whose metadata are elsewhere in the partition.
#[test]
fn a_blu_ray_image_has_the_files_of_the_folder() {
    let s = bdmv_scratch();
    let (index, clip) = (pattern(1, 100), pattern(7, 5000));
    // Names over more than one block.
    for n in 0..60 {
        s.file(
            &format!("BDMV/AUXDATA/a longer name for sound {n}.bdmv"),
            &[n; 10],
        );
    }
    let mut old = DirImage::open(s.path()).unwrap();
    let old_fs = udf::read_filesystem(&mut old).unwrap();
    let mut img = blu_ray_image(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    assert_eq!(fs.metadata_start(), fs.partition_start() + 32);
    assert_eq!(fs.volume_id, old_fs.volume_id);
    let names = |fs: &udf::UdfFs| -> Vec<_> {
        let dir = fs.find_dir("/BDMV/AUXDATA").unwrap();
        dir.entries
            .iter()
            .map(|e| (e.name.clone(), e.size))
            .collect()
    };
    assert_eq!(names(&fs).len(), 60);
    assert_eq!(names(&fs), names(&old_fs));
    let read = |img: &mut DirImage, path| fs.read_file(img, path).unwrap();
    assert_eq!(read(&mut img, "/BDMV/index.bdmv"), index);
    assert_eq!(read(&mut img, "/BDMV/STREAM/00000.m2ts"), clip);
    let last = "/BDMV/AUXDATA/a longer name for sound 59.bdmv";
    assert_eq!(read(&mut img, last), [59; 10]);
    // Both copies of the volume descriptors say the same. Their tags name their own sector.
    let mut anchor = [0; SECTOR];
    img.read_sectors(256, &mut anchor, true).unwrap();
    let [main, reserve] = [20, 28].map(|at| {
        let lba = u32::from_le_bytes(anchor[at..at + 4].try_into().unwrap());
        let mut blocks = vec![0; 3 * SECTOR];
        img.read_sectors(lba, &mut blocks, true).unwrap();
        blocks
    });
    for (a, b) in main.chunks(SECTOR).zip(reserve.chunks(SECTOR)) {
        assert!(a[0] != 0 && a[16..] == b[16..]);
    }

    // The mirror takes over when the first metadata file is damaged.
    let entry = fs.partition_start() + 1;
    img.meta.insert(entry, Box::new([0xFF; SECTOR]));
    let fs = udf::read_filesystem(&mut img).unwrap();
    assert!(fs.metadata_start() > fs.partition_start() + 4096 - 320);
    assert_eq!(fs.read_file(&mut img, "/BDMV/index.bdmv").unwrap(), index);
}
