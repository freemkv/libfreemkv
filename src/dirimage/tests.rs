//! Tests for the synthetic-image source.
//!
//! Round-tripping through `udf::read_filesystem` is a REGRESSION NET, not an
//! oracle: it proves `parse(write(x)) == x`, which any assumption shared by
//! writer and parser (tag checksum convention, AD stride, descriptor
//! placement) is invisible to. The external check — writing the image to a
//! file and asking the operating system to mount it — is the part that can
//! fail independently, and it is `write_and_mount_externally` below (ignored
//! by default: it shells out and needs a mountable host).

use super::*;
use crate::udf;
use std::io::Write;

/// A scratch directory that removes itself.
pub(crate) struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let p = Self::unique_path(tag);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }

    // A monotonic counter, not a timestamp: macOS's clock resolves to only a microsecond, which
    // collides across parallel tests sharing a tag.
    fn unique_path(tag: &str) -> PathBuf {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let uniq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "freemkv-dirimage-{tag}-{}-{uniq}",
            std::process::id()
        ));
        p
    }
    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
    fn file(&self, rel: &str, bytes: &[u8]) {
        let p = self.0.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(bytes).unwrap();
    }
    fn dir(&self, rel: &str) {
        std::fs::create_dir_all(self.0.join(rel)).unwrap();
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Deterministic filler so a mis-offset read is visible as wrong CONTENT, not
/// just a wrong length.
fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u32).wrapping_mul(31).wrapping_add(seed as u32) as u8)
        .collect()
}

/// A minimal but structurally real Blu-ray folder.
fn bdmv_scratch() -> (Scratch, Vec<u8>, Vec<u8>) {
    let s = Scratch::new("bdmv");
    let index = pattern(1, 100);
    let clip = pattern(7, 5000);
    s.file("BDMV/index.bdmv", &index);
    s.file("BDMV/PLAYLIST/00000.mpls", &pattern(3, 300));
    s.file("BDMV/CLIPINF/00000.clpi", &pattern(5, 700));
    s.file("BDMV/STREAM/00000.m2ts", &clip);
    (s, index, clip)
}

// Every Scratch must own a distinct directory, or a parallel test's remove_dir_all deletes
// another's files mid-read.
#[test]
fn scratch_paths_are_unique_even_at_clock_resolution() {
    let paths: Vec<PathBuf> = (0..1000).map(|_| Scratch::unique_path("uniq")).collect();
    let distinct: std::collections::HashSet<&PathBuf> = paths.iter().collect();
    assert_eq!(
        distinct.len(),
        paths.len(),
        "every Scratch must own a distinct path; a timestamp-based name collides \
         under macOS's microsecond clock and lets one parallel test delete \
         another's files mid-read"
    );
}

// ── The de-risking spike ────────────────────────────────────────────────────

/// THE load-bearing assertion: metadata synthesized here must be parseable by
/// the PRODUCTION read_filesystem, unmodified — else nothing above the sector
/// layer can consume a dir:// source.
#[test]
fn production_parser_reads_the_synthesized_tree() {
    let (s, index, clip) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs =
        udf::read_filesystem(&mut img).expect("read_filesystem must mount the synthetic image");

    assert!(fs.find_dir("/BDMV").is_some(), "BDMV must be a directory");
    assert!(fs.find_dir("/BDMV/PLAYLIST").is_some());
    assert!(fs.find_dir("/BDMV/CLIPINF").is_some());
    assert!(fs.find_dir("/BDMV/STREAM").is_some());

    let stream = fs.find_dir("/BDMV/STREAM").unwrap();
    let names: Vec<&str> = stream.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["00000.m2ts"]);
    assert_eq!(stream.entries[0].size, clip.len() as u64);

    // Bytes, not just shape: a wrong AD offset or a wrong partition base would
    // still produce a plausible tree.
    assert_eq!(
        fs.read_file(&mut img, "/BDMV/index.bdmv").unwrap(),
        index,
        "read_file must return the host file's bytes"
    );
    assert_eq!(
        fs.read_file(&mut img, "/BDMV/STREAM/00000.m2ts").unwrap(),
        clip
    );
}

/// `file_extents` is what the rip pipeline actually reads a title through, so
/// the extents must be absolute, in range, and cover the file exactly.
#[test]
fn file_extents_are_absolute_and_readable() {
    let (s, _, clip) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();

    let exts = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap();
    assert_eq!(exts.len(), 1);
    let (lba, sectors) = exts[0];
    assert!(lba > 0, "bluray.rs:137 drops any extent at LBA 0");
    assert_eq!(sectors as usize, clip.len().div_ceil(SECTOR));
    assert!(lba + sectors <= img.capacity_sectors());

    // Read them the way the mux does and compare against the file.
    let mut buf = vec![0u8; sectors as usize * SECTOR];
    img.read_sectors(lba, sectors as u16, &mut buf, false)
        .unwrap();
    assert_eq!(&buf[..clip.len()], &clip[..]);
    assert!(
        buf[clip.len()..].iter().all(|&b| b == 0),
        "the tail sector must be zero-padded"
    );

    // And `file_start_lba` — the term `ifo.rs` adds its IFO offsets to — must
    // agree with the first extent.
    assert_eq!(
        fs.file_start_lba(&mut img, "/BDMV/STREAM/00000.m2ts")
            .unwrap(),
        lba
    );
}

// A file past the 30-bit allocation-descriptor ceiling comes back as multiple
// extents summing to the file size — the multi-extent case the single-AD
// fixture in udf.rs never covered. Uses a sparse file to cost no disk space.
#[test]
fn a_file_past_the_ad_ceiling_reads_back_as_multiple_extents() {
    let s = Scratch::new("big");
    s.file("BDMV/index.bdmv", &pattern(1, 16));
    s.dir("BDMV/STREAM");
    let big = s.path().join("BDMV/STREAM/00000.m2ts");
    let size = super::layout::MAX_AD_BYTES + 3 * SECTOR as u64;
    let f = std::fs::File::create(&big).unwrap();
    f.set_len(size).unwrap();
    drop(f);

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let entry = fs
        .find_dir("/BDMV/STREAM")
        .unwrap()
        .entries
        .iter()
        .find(|e| e.name == "00000.m2ts")
        .unwrap();
    assert_eq!(entry.size, size, "declared size survives the split");

    let exts = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap();
    assert_eq!(exts.len(), 2, "one AD cannot hold a 1 GiB+ file");
    assert_eq!(
        exts.iter().map(|(_, s)| *s as u64).sum::<u64>(),
        size.div_ceil(SECTOR as u64),
        "the extents must cover the whole file"
    );
    assert_eq!(
        exts[1].0,
        exts[0].0 + exts[0].1,
        "the second extent starts where the first ends"
    );
}

// Past the 30-bit AD ceiling, each extent reads its own bytes of the file: a read at an
// extent's start, one sector in, and a batch crossing the extent boundary.
#[test]
fn a_multi_extent_file_reads_each_extents_own_bytes() {
    use std::io::Seek;
    let s = Scratch::new("bigdata");
    s.file("BDMV/index.bdmv", &pattern(1, 16));
    s.dir("BDMV/STREAM");
    let big = s.path().join("BDMV/STREAM/00000.m2ts");
    let ad = super::layout::MAX_AD_BYTES;
    let size = ad + 3 * SECTOR as u64;
    let mut f = std::fs::File::create(&big).unwrap();
    f.set_len(size).unwrap();
    for (at, b) in [
        (0, 0xA1u8),
        (ad - SECTOR as u64, 0xB2),
        (ad, 0xC3),
        (ad + SECTOR as u64, 0xD4),
    ] {
        f.seek(SeekFrom::Start(at)).unwrap();
        f.write_all(&[b]).unwrap();
    }
    drop(f);

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let exts = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap();
    assert_eq!(exts.len(), 2);
    let (first, second) = (exts[0].0, exts[1].0);
    let head = |img: &mut DirImage, lba: u32, n: u16| {
        let mut buf = vec![0u8; n as usize * SECTOR];
        img.read_sectors(lba, n, &mut buf, false).unwrap();
        (0..n as usize)
            .map(|i| buf[i * SECTOR])
            .collect::<Vec<u8>>()
    };
    assert_eq!(head(&mut img, first, 1), [0xA1]);
    assert_eq!(head(&mut img, second, 1), [0xC3]);
    assert_eq!(
        head(&mut img, second + 1, 1),
        [0xD4],
        "one sector into the extent"
    );
    let last = first + exts[0].1 - 1;
    assert_eq!(
        head(&mut img, last, 3),
        [0xB2, 0xC3, 0xD4],
        "a batch crossing the extent boundary"
    );
}

/// An IN-RANGE gap (a sector below capacity that no extent covers) reads as
/// zeros, not an error — a real image has unrecorded sectors too, and
/// `read_filesystem` probes fixed LBAs (256, the VDS window) before it knows
/// what is there. But a read AT OR BEYOND the image's own capacity is out of
/// range: a real file/ISO source errors there, so DirImage must too rather than
/// fabricate zeros and let an oversized offset fill an output with nothing.
#[test]
fn an_in_range_gap_reads_zeros_but_a_past_capacity_read_errors() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();

    // In-range gap: sector 200 sits below the data floor and covers no file.
    let mut buf = [0xAAu8; SECTOR];
    let n = img.read_sectors(200, 1, &mut buf, false).unwrap();
    assert_eq!(n, SECTOR);
    assert!(
        buf.iter().all(|&b| b == 0),
        "an in-range gap reads as zeros"
    );

    // A read that BEGINS past the image's capacity is refused, not zero-filled.
    let mut buf = [0xAAu8; SECTOR * 2];
    assert!(
        img.read_sectors(cap + 10, 2, &mut buf, false).is_err(),
        "a read that begins past capacity must be refused, not fabricated"
    );

    // A read that STARTS in range but overshoots the end still succeeds, tail
    // zero-padded — the mux's final batch and the FS scan both rely on that.
    let mut buf = vec![0xAAu8; SECTOR * 4];
    let n = img.read_sectors(cap - 1, 4, &mut buf, false).unwrap();
    assert_eq!(
        n,
        SECTOR * 4,
        "an in-range start may overshoot and zero-pad"
    );
}

/// Two runs over the same unchanged folder must produce the same image, byte
/// for byte. Non-determinism here would make `dir:// -> iso://` output differ
/// run to run for no reason, and would make every golden test flaky.
#[test]
fn the_same_folder_synthesizes_the_same_image() {
    let (s, _, _) = bdmv_scratch();
    let mut a = DirImage::open(s.path()).unwrap();
    let mut b = DirImage::open(s.path()).unwrap();
    assert_eq!(a.capacity_sectors(), b.capacity_sectors());
    let mut buf_a = vec![0u8; SECTOR * 64];
    let mut buf_b = vec![0u8; SECTOR * 64];
    for start in [0u32, 256, 320, 4096] {
        a.read_sectors(start, 64, &mut buf_a, false).unwrap();
        b.read_sectors(start, 64, &mut buf_b, false).unwrap();
        assert_eq!(buf_a, buf_b, "sectors from {start} differ between runs");
    }
}

// A directory whose FID list spans several 2048-byte blocks, read back through the production
// parser; also exercises handle-cache eviction.
#[test]
fn a_directory_spanning_many_blocks_reads_back_whole() {
    const N: usize = 200;
    let s = Scratch::new("wide");
    s.file("BDMV/index.bdmv", &pattern(1, 16));
    for i in 0..N {
        s.file(
            &format!("BDMV/STREAM/{i:05}.m2ts"),
            &pattern(i as u8, 1000 + i),
        );
    }

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let stream = fs.find_dir("/BDMV/STREAM").unwrap();
    assert_eq!(
        stream.entries.len(),
        N,
        "every FID must survive the block boundaries"
    );
    assert!(
        stream.size > SECTOR as u64,
        "the fixture must actually span blocks, or it proves nothing"
    );

    // Read every file back, in an order that thrashes the handle cache.
    for i in (0..N).rev() {
        let path = format!("/BDMV/STREAM/{i:05}.m2ts");
        assert_eq!(
            fs.read_file(&mut img, &path).unwrap(),
            pattern(i as u8, 1000 + i),
            "{path} came back wrong"
        );
    }
}

// ── Rejection gates ─────────────────────────────────────────────────────────

/// A 3D folder must be REFUSED, not planned. `bluray.rs:127` sets `is_3d` the
/// moment an `.ssif` resolves, and this planner has no extent aliasing, so a
/// planned 3D image would rip the wrong bytes and report success.
#[test]
fn a_3d_folder_is_rejected_rather_than_mis_planned() {
    let s = Scratch::new("ssif");
    s.file("BDMV/index.bdmv", &pattern(1, 16));
    s.file("BDMV/STREAM/00000.m2ts", &pattern(2, 4096));
    s.file("BDMV/STREAM/SSIF/00000.ssif", &pattern(3, 8192));
    let err = DirImage::open(s.path()).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_SSIF_UNSUPPORTED);
}

/// A folder with no disc structure at all is not an image.
#[test]
fn a_folder_with_no_disc_structure_is_rejected() {
    let s = Scratch::new("empty");
    s.file("readme.txt", b"not a disc");
    let err = DirImage::open(s.path()).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_UNSUPPORTED_TREE);
}

/// A file that shrinks between planning and reading is an ERROR. Zero-filling
/// the difference would produce a truncated rip that exits 0.
#[test]
fn a_file_that_shrinks_after_planning_fails_the_read() {
    let (s, _, clip) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let (lba, sectors) = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap()[0];
    assert!(clip.len() > SECTOR);

    // Truncate the backing file behind the image's back.
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(s.path().join("BDMV/STREAM/00000.m2ts"))
        .unwrap();
    f.set_len(16).unwrap();
    drop(f);

    let mut buf = vec![0u8; sectors as usize * SECTOR];
    let err = img
        .read_sectors(lba, sectors as u16, &mut buf, false)
        .unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_FILE_CHANGED);
}

/// Bump a file's mtime by a minute without changing its length.
fn touch_later(path: &std::path::Path) {
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    let t = f.metadata().unwrap().modified().unwrap() + std::time::Duration::from_secs(60);
    f.set_modified(t).unwrap();
}

/// An IFO rewritten in place at the SAME length still moves VOB placement, so a later
/// mtime must fail the read; a same-length, later-mtime VOB (size-only check) must not.
#[test]
fn an_ifo_rewritten_at_the_same_length_fails_but_a_touched_vob_does_not() {
    let s = Scratch::new("ifo-mtime");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let ext = |img: &mut DirImage, p: &str| fs.file_extents(img, p).unwrap()[0];
    let (ifo_lba, _) = ext(&mut img, "/VIDEO_TS/VTS_01_0.IFO");
    let (vob_lba, _) = ext(&mut img, "/VIDEO_TS/VTS_01_1.VOB");
    let mut buf = vec![0u8; SECTOR];

    touch_later(&s.path().join("VIDEO_TS/VTS_01_1.VOB"));
    img.read_sectors(vob_lba, 1, &mut buf, false)
        .expect("size-only files ignore mtime");

    touch_later(&s.path().join("VIDEO_TS/VTS_01_0.IFO"));
    let err = img.read_sectors(ifo_lba, 1, &mut buf, false).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_FILE_CHANGED);
}

// ── DVD placement ───────────────────────────────────────────────────────────

/// Build a `VTS_01_0.IFO` body whose VOB pointers are the given sector
/// offsets. Only the fields the planner and `ifo.rs` read are filled.
fn vts_ifo(len: usize, vtsm_vobs: u32, vtstt_vobs: u32) -> Vec<u8> {
    let mut v = vec![0u8; len.max(0xC8)];
    v[0..12].copy_from_slice(b"DVDVIDEO-VTS");
    v[0xC0..0xC4].copy_from_slice(&vtsm_vobs.to_be_bytes());
    v[0xC4..0xC8].copy_from_slice(&vtstt_vobs.to_be_bytes());
    v
}

// THE DVD invariant. ifo.rs:554-556 computes vob_start_sector as
// file_start_lba(VTS_01_0.IFO) + vtstt_vobs, so the planner must place
// VTS_01_1.VOB at exactly that sector, or the wrong bytes rip silently.
#[test]
fn vtstt_vobs_lands_on_the_first_sector_of_the_title_vob() {
    let s = Scratch::new("dvd");
    // IFO is 2 sectors; menu VOB 3 sectors; so the natural, gap-free layout
    // puts the title VOB 5 sectors past the IFO. Declare exactly that.
    let ifo_sectors = 2u32;
    let menu_sectors = 3u32;
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file(
        "VIDEO_TS/VTS_01_0.IFO",
        &vts_ifo(
            ifo_sectors as usize * SECTOR,
            ifo_sectors,
            ifo_sectors + menu_sectors,
        ),
    );
    s.file(
        "VIDEO_TS/VTS_01_0.VOB",
        &pattern(9, menu_sectors as usize * SECTOR),
    );
    let title = pattern(11, 4 * SECTOR);
    s.file("VIDEO_TS/VTS_01_1.VOB", &title);

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();

    let ifo_lba = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_0.IFO")
        .unwrap();
    let vob_lba = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap();
    let menu_lba = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_0.VOB")
        .unwrap();

    assert_eq!(
        ifo_lba + ifo_sectors + menu_sectors,
        vob_lba,
        "vtstt_vobs must resolve to VTS_01_1.VOB's first sector"
    );
    assert_eq!(
        ifo_lba + ifo_sectors,
        menu_lba,
        "vtsm_vobs must resolve to VTS_01_0.VOB's first sector"
    );

    // And the bytes at that sector really are the title VOB's.
    let mut buf = vec![0u8; SECTOR];
    img.read_sectors(vob_lba, 1, &mut buf, false).unwrap();
    assert_eq!(buf, title[..SECTOR]);
}

/// Continuation VOBs are one logical stream split at the 1 GB file limit, and
/// cell sector addresses run continuously across the split, so they must be
/// back-to-back with ZERO gap.
#[test]
fn continuation_vobs_are_contiguous() {
    let s = Scratch::new("dvdmulti");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, 3 * SECTOR));
    s.file("VIDEO_TS/VTS_01_2.VOB", &pattern(2, 2 * SECTOR));
    s.file("VIDEO_TS/VTS_01_3.VOB", &pattern(3, SECTOR));

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let at = |img: &mut DirImage, n: u32| {
        fs.file_start_lba(img, &format!("/VIDEO_TS/VTS_01_{n}.VOB"))
            .unwrap()
    };
    let (a, b, c) = (at(&mut img, 1), at(&mut img, 2), at(&mut img, 3));
    assert_eq!(b, a + 3, "VTS_01_2.VOB immediately follows _1");
    assert_eq!(c, b + 2, "VTS_01_3.VOB immediately follows _2");
}

/// The negative case: an offset that cannot be satisfied must be a typed
/// error naming the file, NOT a silent misplacement. Here `vtstt_vobs` is 1,
/// which would put the title VOB inside the 2-sector IFO.
#[test]
fn an_unsatisfiable_vob_offset_errors_instead_of_misplacing() {
    let s = Scratch::new("dvdbad");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(2 * SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));

    let err = DirImage::open(s.path()).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_PLACEMENT);
    assert!(
        err.to_string().contains("VTS_01_1.VOB"),
        "the error must name the file it could not place, got {err}"
    );
}

/// A gap-inducing offset (bigger than the natural packing) is legal: the
/// planner leaves a hole rather than failing. Real discs pad between title
/// sets.
#[test]
fn an_oversized_vob_offset_leaves_a_gap_rather_than_failing() {
    let s = Scratch::new("dvdgap");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 64));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let ifo = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_0.IFO")
        .unwrap();
    let vob = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap();
    assert_eq!(vob, ifo + 64);
    // The hole reads as zeros.
    let mut buf = vec![0u8; SECTOR];
    img.read_sectors(ifo + 10, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0));
}

// A file inside a SUBDIRECTORY of VIDEO_TS must still have its data placed. Audit finding: the
// DVD branch's follow-up loop skipped that directory.
#[test]
fn a_file_below_video_ts_is_placed_not_just_declared() {
    let s = Scratch::new("dvdsubdir");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 2));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));
    let payload = pattern(7, SECTOR);
    s.file("VIDEO_TS/EXTRA/notes.bin", &payload);

    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let got = fs
        .read_file(&mut img, "/VIDEO_TS/EXTRA/notes.bin")
        .expect("the file must be readable");
    assert_eq!(
        got, payload,
        "a file below VIDEO_TS must read back as its real contents, not zeros"
    );
}

// A VOBS offset far past the content must be REFUSED, not honoured, or a u32 sector count (~8.8
// TB) can fill an iso:// destination with zeros.
#[test]
fn a_vob_offset_past_the_image_cap_is_refused() {
    let s = Scratch::new("dvdcap");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    // 100,000,000 sectors is ~200 GB — past the 128 GiB ceiling.
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 100_000_000));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));

    let err = DirImage::open(s.path()).expect_err("an image this large must be refused");
    assert!(
        matches!(err, crate::error::Error::DirImageTooLarge),
        "expected the size cap to fire, got {err:?}"
    );
}

/// End to end through the real scanner: a DVD folder must enumerate titles the
/// same way an ISO of the same disc would, which is the whole point of
/// synthesizing a real filesystem rather than faking a tree.
#[test]
fn scan_image_enumerates_a_bdmv_folder() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    // Playlist is filler, no titles expected; this asserts the scan reaches the
    // BD enumerator at all (would return `UdfNotFilesystem` if unparseable).
    let disc = crate::disc::Disc::scan_image(&mut img, cap, &crate::disc::ScanOptions::default())
        .expect("scan_image must accept a synthesized BDMV image");
    assert!(!disc.encrypted, "a decrypted folder has no AACS directory");
    assert_eq!(disc.content_format, crate::disc::ContentFormat::BdTs);
    assert_eq!(disc.capacity_sectors, cap);
}

// ── Folder-level encryption verdict (`session::scan_dir`) ───────────────────

/// A one-PlayItem MPLS long enough that `parse_playlist` keeps it (it drops
/// anything under 30 s as a menu stub).
pub(crate) fn one_item_mpls(clip_id: &[u8; 5]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"MPLS0200");
    buf.extend_from_slice(&40u32.to_be_bytes()); // playlist_start
    buf.extend_from_slice(&[0u8; 28]); // mark_start placeholder + pad to 40

    let pl = buf.len();
    buf.extend_from_slice(&[0u8; 4]); // length placeholder
    buf.extend_from_slice(&[0u8; 2]); // reserved
    buf.extend_from_slice(&1u16.to_be_bytes()); // num_play_items
    buf.extend_from_slice(&[0u8; 2]); // num_sub_paths

    let mut item = Vec::new();
    item.extend_from_slice(clip_id);
    item.extend_from_slice(b"M2TS");
    item.push(0); // connection condition
    item.extend_from_slice(&[0u8; 2]);
    item.extend_from_slice(&0u32.to_be_bytes()); // in_time
    item.extend_from_slice(&(45_000u32 * 120).to_be_bytes()); // out_time: 2 min
    item.extend_from_slice(&[0u8; 8]); // UO mask
    item.push(0);
    item.push(0);
    item.extend_from_slice(&[0u8; 2]);
    // Empty STN table: length, reserved, eight zero counts, reserved.
    item.extend_from_slice(&16u16.to_be_bytes());
    item.extend_from_slice(&[0u8; 16]);
    buf.extend_from_slice(&(item.len() as u16).to_be_bytes());
    buf.extend_from_slice(&item);

    let pl_len = (buf.len() - pl - 4) as u32;
    buf[pl..pl + 4].copy_from_slice(&pl_len.to_be_bytes());

    let mark_start = buf.len() as u32;
    buf[12..16].copy_from_slice(&mark_start.to_be_bytes());
    buf.extend_from_slice(&2u32.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes()); // no marks
    buf
}

/// A CLPI with only the fields `clpi::parse` needs: magic, zeroed section
/// starts, and the source packet count at 56.
pub(crate) fn minimal_clpi(source_packets: u32) -> Vec<u8> {
    let mut d = vec![0u8; 60];
    d[0..4].copy_from_slice(b"HDMV");
    d[4..8].copy_from_slice(b"0200");
    d[56..60].copy_from_slice(&source_packets.to_be_bytes());
    d
}

// A BD folder that enumerates a title, so the AACS content probe has an extent to sample;
// `scrambled` sets the CPI bits and withholds TS sync.
pub(crate) fn playable_bdmv(tag: &str, scrambled: bool) -> Scratch {
    let s = Scratch::new(tag);
    let packets = 4096u32;
    let mut m2ts = vec![0x5Au8; packets as usize * 192];
    for p in m2ts.chunks_mut(192) {
        p[0] = if scrambled { 0xC0 } else { 0x00 };
        p[4] = if scrambled { 0xAB } else { 0x47 };
    }
    s.file("BDMV/index.bdmv", &pattern(1, 64));
    s.file("BDMV/PLAYLIST/00000.mpls", &one_item_mpls(b"00000"));
    s.file("BDMV/CLIPINF/00000.clpi", &minimal_clpi(packets));
    s.file("BDMV/STREAM/00000.m2ts", &m2ts);
    s
}

/// The folder must enumerate a title through the real BD scanner — the whole
/// reason for synthesizing a filesystem instead of faking a tree.
#[test]
fn a_bd_folder_enumerates_its_title_through_scan_dir() {
    let s = playable_bdmv("play", false);
    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert_eq!(disc.titles.len(), 1, "the playlist must produce one title");
    assert!(!disc.titles[0].extents.is_empty(), "with real extents");
    assert!(!disc.encrypted);
}

/// A folder that kept its `AACS/` directory but whose content is in the clear
/// must be treated as DECRYPTED. Tree shape claims encryption
/// (`disc/mod.rs:1992`); the content is the evidence that overrides it.
#[test]
fn an_aacs_directory_over_clear_content_is_treated_as_decrypted() {
    let s = playable_bdmv("aacsclear", false);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);

    // Without the probe this is what the scan alone concludes.
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    let raw =
        crate::disc::Disc::scan_image(&mut img, cap, &crate::disc::ScanOptions::default()).unwrap();
    assert!(raw.encrypted, "tree shape alone says encrypted");

    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert!(
        !disc.encrypted,
        "sampled content units are clear, so the folder is decrypted"
    );
    assert!(disc.aacs_error.is_none(), "and no key is demanded");
}

/// The other verdict: a folder whose content units really are flagged and scrambled is
/// a raw encrypted copy. It keeps its AACS verdict, so it is keyed and decrypted like an
/// image of the same disc (every input passes the one decryption stage).
#[test]
fn an_aacs_folder_with_scrambled_content_scans_encrypted() {
    let s = playable_bdmv("aacsenc", true);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);
    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert!(disc.encrypted, "scrambled content keeps the AACS verdict");
    assert!(disc.aacs.is_some());
}

// ── The OTHER door: `dir://` through the PES input path ─────────────────────
// `scan_dir` and `mux::resolve::input("dir://…")` once disagreed: only `scan_dir`
// re-judged the verdict from CONTENT. Fixed via `apply_folder_encryption_verdict`.

/// The two doors must AGREE: same folder, same verdict, same extents. Stated as a differential,
/// not a bare is_ok(), so it cannot go vacuous.
#[test]
fn both_doors_agree_on_a_clear_folder_that_kept_its_aacs_directory() {
    // Spawns the prefetch producer, a Drive holder.
    let _serial = crate::sector::prefetched::holder_test_lock();
    // `s` MUST outlive `stream`: the pipeline's producer thread is still
    // reading the folder until the stream is dropped, and `Scratch::drop`
    // removes the directory out from under it.
    let s = playable_bdmv("dirdoor", false);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);

    // Door 1 — the scan path.
    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert!(
        !disc.encrypted,
        "door 1 must judge the clear folder decrypted"
    );
    let scanned_extents = disc.titles[0].extents.clone();
    assert!(
        !scanned_extents.is_empty(),
        "fixture must have real extents"
    );

    // Door 2 — the PES input path the CLI actually rips through.
    let url = format!("dir://{}", s.path().display());
    let stream = crate::input(
        &url,
        &crate::InputOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .expect("dir:// input must open a clear folder, exactly as scan_dir does");
    assert_eq!(
        stream.info().extents,
        scanned_extents,
        "the two doors selected different titles from the same folder"
    );
    drop(stream);
}

// An ISO probe runs the same verdict when encrypted with no AACS state (key file stripped):
// clear content is judged decrypted, scrambled content keeps the verdict.
#[test]
fn an_encrypted_verdict_without_aacs_state_is_rejudged_from_content() {
    for (scrambled, want) in [(false, false), (true, true)] {
        let s = playable_bdmv("noaacsstate", scrambled);
        let (mut disc, mut reader) =
            crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
        disc.encrypted = true;
        disc.aacs = None;
        crate::session::apply_folder_encryption_verdict(&mut reader, &mut disc, None).unwrap();
        assert_eq!(disc.encrypted, want);
    }
}

// HP3: the `Url` arm reports read progress like every other arm (it used to pass no events).
#[test]
fn a_dir_url_mux_reports_read_progress_to_the_ctx() {
    let _serial = crate::sector::prefetched::holder_test_lock();
    let s = playable_bdmv("direvents", false);
    let read = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen = read.clone();
    let ctx =
        crate::Ctx::default().with_events(std::sync::Arc::new(move |e: &crate::Event<'_>| {
            if let crate::Event::BytesRead { bytes, .. } = *e {
                seen.store(bytes, std::sync::atomic::Ordering::Relaxed);
            }
        }));
    let url = format!("dir://{}", s.path().display());
    // The fixture's TS carries no PES, so the drain refuses as NoStreams after reading it all.
    let _ = crate::mux_url(&url, None, "null://", &crate::MuxOptions::default(), &ctx);
    assert_eq!(
        read.load(std::sync::atomic::Ordering::Relaxed),
        4096 * 192,
        "every byte of the title's extent was reported read"
    );
}

// An ISO (folder=false) of a decrypted BD that kept `AACS/` but lost its key file scans
// encrypted with no AACS state; `probe_image` must re-judge it from content (the
// `folder || iso` condition) so it muxes clear rather than refusing NoDiscKey/E7031.
#[test]
fn an_iso_of_a_clear_bd_with_a_stripped_key_file_probes_clear() {
    use crate::sector::SectorSource;
    let s = playable_bdmv("isostripped", false);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    let iso = Scratch::new("isostripped-out");
    let iso_path = iso.path().join("disc.iso");
    let mut out = std::fs::File::create(&iso_path).unwrap();
    let mut buf = vec![0u8; 64 * 2048];
    let mut lba = 0u32;
    while lba < cap {
        let n = (cap - lba).min(64);
        let b = &mut buf[..n as usize * 2048];
        img.read_sectors(lba, n as u16, b, false).unwrap();
        out.write_all(b).unwrap();
        lba += n;
    }
    drop(out);

    let probe = crate::disc::ScanOptions::default();
    let mut raw = crate::io::file_sector_source::FileSectorSource::open(&iso_path).unwrap();
    let raw_cap = raw.capacity_sectors();
    let before = crate::disc::Disc::scan_image(&mut raw, raw_cap, &probe).unwrap();
    assert!(
        before.encrypted && before.aacs.is_none(),
        "fixture must scan encrypted with no AACS state"
    );

    let (disc, _reader) = crate::mux::source::probe_image(&iso_path, false, &probe).unwrap();
    assert!(!disc.encrypted, "clear content overrides the tree shape");
    crate::keys::disc_gate(&disc, false).expect("a clear ISO passes the gate");
}

// The other verdict, same door: a truly scrambled folder with no key is refused before any
// output with the standard no-key code (E7022), never muxed as ciphertext.
#[test]
fn a_scrambled_folder_with_no_key_is_refused_through_the_dir_url_door() {
    let s = playable_bdmv("dirdoorenc", true);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);

    let url = format!("dir://{}", s.path().display());
    let err = match crate::input(
        &url,
        &crate::InputOptions::default(),
        &crate::ctx::Ctx::default(),
    ) {
        Ok(_) => panic!("a scrambled folder must not open as a PES source"),
        Err(e) => e,
    };
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_NO_DISC_KEY),
        "expected the no-key code, got: {err}"
    );
}

// ── External oracle ─────────────────────────────────────────────────────────

/// Write a synthesized image to a real file and ask the OS to mount it — the only check here
/// not circular with the encoder. Ignored by default (shells out to hdiutil).
#[test]
#[ignore = "external: shells out to hdiutil/mount"]
fn write_and_mount_externally() {
    let s = Scratch::new("mount");
    s.file("BDMV/index.bdmv", &pattern(1, 100));
    s.file("BDMV/PLAYLIST/00000.mpls", &pattern(3, 300));
    s.file("BDMV/STREAM/00000.m2ts", &pattern(7, 5000));

    let mut img = DirImage::open(s.path()).unwrap();
    // `.iso`, not `.udf`: hdiutil dispatches on the extension and answers
    // "image not recognized" for a raw sector image it has no handler for —
    // which is a statement about the filename, not about the volume.
    let out = s
        .path()
        .parent()
        .unwrap()
        .join(format!("freemkv-dirimage-{}.iso", std::process::id()));
    let mut f = std::fs::File::create(&out).unwrap();
    let cap = img.capacity_sectors();
    let mut buf = vec![0u8; SECTOR * 64];
    let mut lba = 0u32;
    while lba < cap {
        let n = (cap - lba).min(64) as u16;
        img.read_sectors(lba, n, &mut buf, false).unwrap();
        f.write_all(&buf[..n as usize * SECTOR]).unwrap();
        lba += n as u32;
    }
    f.sync_all().unwrap();
    drop(f);

    println!("image written to {}", out.display());
    let attach = std::process::Command::new("hdiutil")
        .args(["attach", "-nobrowse", "-readonly", "-noverify"])
        .arg(&out)
        .output()
        .expect("hdiutil must be runnable");
    println!(
        "hdiutil attach status={} stdout={} stderr={}",
        attach.status,
        String::from_utf8_lossy(&attach.stdout),
        String::from_utf8_lossy(&attach.stderr)
    );
    let stdout = String::from_utf8_lossy(&attach.stdout).into_owned();
    let mount = stdout
        .lines()
        .find_map(|l| {
            l.split_whitespace()
                .last()
                .filter(|p| p.starts_with("/Volumes/"))
        })
        .map(PathBuf::from);
    // Content, not just "it mounted": the OS's own UDF driver must hand back
    // the same bytes the host file holds, which is the assertion that shares
    // nothing with this crate's parser.
    let same = mount
        .as_ref()
        .map(|m| std::fs::read(m.join("BDMV/STREAM/00000.m2ts")).ok() == Some(pattern(7, 5000)));
    if attach.status.success()
        && let Some(dev) = stdout.split_whitespace().next()
    {
        let _ = std::process::Command::new("hdiutil")
            .args(["detach", dev])
            .output();
    }
    let _ = std::fs::remove_file(&out);
    assert!(
        attach.status.success(),
        "the OS refused to mount the synthesized image"
    );
    assert_eq!(
        same,
        Some(true),
        "the OS mounted the image but read back different bytes"
    );
}

// Diagnostic (opt-in): verify the DVD placement invariant for every title set
// in a REAL folder. Run with FMKV_DVD_FOLDER=/path/to/tree cargo test --lib
// dvd_placement_invariant_on_a_real_folder -- --ignored --nocapture
#[test]
#[ignore = "diagnostic: needs FMKV_DVD_FOLDER pointing at a real VIDEO_TS tree"]
fn dvd_placement_invariant_on_a_real_folder() {
    let Ok(dir) = std::env::var("FMKV_DVD_FOLDER") else {
        return;
    };
    let mut img = DirImage::open(std::path::Path::new(&dir)).expect("open");
    let fs = udf::read_filesystem(&mut img).expect("udf");
    let mut bad = 0;
    for n in 1..=25u32 {
        let ifo = format!("/VIDEO_TS/VTS_{n:02}_0.IFO");
        let vob = format!("/VIDEO_TS/VTS_{n:02}_1.VOB");
        let (Ok(ifo_lba), Ok(vob_lba)) = (
            fs.file_start_lba(&mut img, &ifo),
            fs.file_start_lba(&mut img, &vob),
        ) else {
            continue;
        };
        let head = fs
            .read_file_prefix(&mut img, &ifo, 0xC8)
            .unwrap_or_default();
        if head.len() < 0xC8 {
            println!("VTS {n:02}: IFO shorter than 0xC8");
            continue;
        }
        let vtstt = u32::from_be_bytes([head[0xC4], head[0xC5], head[0xC6], head[0xC7]]);
        let want = ifo_lba + vtstt;
        if want != vob_lba {
            bad += 1;
        }
        println!(
            "VTS {n:02}: ifo={ifo_lba} vtstt={vtstt} want={want} vob={vob_lba} {}",
            if want == vob_lba { "ok" } else { "MISMATCH" }
        );
    }
    println!("{bad} title set(s) misplaced");
    assert_eq!(
        bad, 0,
        "the placement invariant must hold for every title set"
    );
}

// Diagnostic (opt-in): dump every title an image scan produces, with the
// numbers canonical_title_order sorts on. Run: FMKV_IMAGE=/path/to.iso
// cargo test --lib dump_titles_for_an_image -- --ignored --nocapture
#[test]
#[ignore = "diagnostic: needs FMKV_IMAGE"]
fn dump_titles_for_an_image() {
    let Ok(path) = std::env::var("FMKV_IMAGE") else {
        return;
    };
    let (disc, _r) = crate::session::scan_iso(
        std::path::Path::new(&path),
        crate::disc::ScanOptions::default(),
    )
    .expect("scan");
    println!(
        "capacity_bytes={} format={:?} css_error={:?} titles={}",
        disc.capacity_bytes,
        disc.format,
        disc.css.as_ref().map(|c| format!("{:?}", c.crack_span)),
        disc.titles.len()
    );
    for (i, t) in disc.titles.iter().enumerate() {
        println!(
            "  [{i}] playlist={:<16} dur={:>8.2}s size={:>12} extents={} streams={}",
            t.playlist,
            t.duration_secs,
            t.size_bytes,
            t.extents.len(),
            t.streams.len()
        );
        for e in t.extents.iter().take(3) {
            println!(
                "        extent lba={} sectors={}",
                e.start_lba, e.sector_count
            );
        }
    }
}

// Diagnostic (opt-in): can each VTS IFO be READ from an image? parse_vmg
// skips a title set whose parse_vts fails, and parse_vts begins by reading
// VTS_nn_0.IFO. This isolates the read.
#[test]
#[ignore = "diagnostic: needs FMKV_IMAGE"]
fn dump_vts_ifo_reads_for_an_image() {
    let Ok(path) = std::env::var("FMKV_IMAGE") else {
        return;
    };
    let mut img =
        crate::io::file_sector_source::FileSectorSource::open(std::path::Path::new(&path))
            .expect("open");
    let fs = udf::read_filesystem(&mut img).expect("udf");
    // VIDEO_TS.IFO FIRST: it carries TT_SRPT, which decides the whole
    // title-set map. Checking only the per-VTS IFOs leaves the input that
    // actually drives enumeration unverified.
    match fs.read_file(&mut img, "/VIDEO_TS/VIDEO_TS.IFO") {
        Ok(b) => {
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for byte in &b {
                h ^= *byte as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            let lba = fs.file_start_lba(&mut img, "/VIDEO_TS/VIDEO_TS.IFO");
            let ext = fs.file_extents(&mut img, "/VIDEO_TS/VIDEO_TS.IFO");
            println!(
                "VMG    : {} bytes fnv={h:016x} start_lba={:?} extents={:?}",
                b.len(),
                lba.as_ref().map_err(|e| e.to_string()),
                ext.as_ref().map(|v| v.to_vec()).map_err(|e| e.to_string())
            );
        }
        Err(e) => println!("VMG    : READ FAILED: {e}"),
    }
    for n in 1..=20u32 {
        let p = format!("/VIDEO_TS/VTS_{n:02}_0.IFO");
        match fs.read_file(&mut img, &p) {
            Ok(b) => {
                // Hash the CONTENT, not just length: two IFOs of equal size and
                // magic can still differ, which is why an earlier pass of this
                // diagnostic wrongly reported the images as identical.
                let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                for byte in &b {
                    h ^= *byte as u64;
                    h = h.wrapping_mul(0x0000_0100_0000_01b3);
                }
                // The two reader-dependent calls parse_vts makes AFTER this
                // read are file_start_lba and the PGCIT parse. Report both.
                let lba = fs.file_start_lba(&mut img, &p);
                let pgcit = if b.len() >= 0xD0 {
                    u32::from_be_bytes([b[0xCC], b[0xCD], b[0xCE], b[0xCF]])
                } else {
                    0
                };
                let pgcit_off = pgcit as usize * 2048;
                println!(
                    "VTS {n:02}: {} bytes fnv={h:016x} lba={:?} pgcit_sector={pgcit} pgcit_off={pgcit_off} in_file={}",
                    b.len(),
                    lba.as_ref().map_err(|e| e.to_string()),
                    pgcit_off < b.len()
                );
            }
            Err(e) => println!("VTS {n:02}: READ FAILED: {e}"),
        }
    }
}

/// Diagnostic (opt-in): how many title sets survive `parse_vmg`, and how many
/// titles does each carry? Splits "the set was dropped" from "the set parsed
/// but yielded fewer titles".
#[test]
#[ignore = "diagnostic: needs FMKV_IMAGE"]
fn dump_title_sets_for_an_image() {
    let Ok(path) = std::env::var("FMKV_IMAGE") else {
        return;
    };
    let mut img =
        crate::io::file_sector_source::FileSectorSource::open(std::path::Path::new(&path))
            .expect("open");
    let fs = udf::read_filesystem(&mut img).expect("udf");
    let info = crate::ifo::parse_vmg(&mut img, &fs).expect("parse_vmg");
    let total: usize = info.title_sets.iter().map(|ts| ts.titles.len()).sum();
    println!("title_sets={} total_titles={total}", info.title_sets.len());
    for ts in &info.title_sets {
        println!("  vts={} titles={}", ts.vts_number, ts.titles.len());
    }
}

/// Build an MPLS with N PlayItems, each naming its own clip.
fn multi_item_mpls(clip_ids: &[&[u8; 5]]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"MPLS0200");
    buf.extend_from_slice(&40u32.to_be_bytes());
    buf.extend_from_slice(&[0u8; 28]);

    let pl = buf.len();
    buf.extend_from_slice(&[0u8; 4]);
    buf.extend_from_slice(&[0u8; 2]);
    buf.extend_from_slice(&(clip_ids.len() as u16).to_be_bytes());
    buf.extend_from_slice(&[0u8; 2]);

    for id in clip_ids {
        let mut item = Vec::new();
        item.extend_from_slice(*id);
        item.extend_from_slice(b"M2TS");
        item.push(0);
        item.extend_from_slice(&[0u8; 2]);
        item.extend_from_slice(&0u32.to_be_bytes());
        item.extend_from_slice(&(45_000u32 * 120).to_be_bytes());
        item.extend_from_slice(&[0u8; 8]);
        item.push(0);
        item.push(0);
        item.extend_from_slice(&[0u8; 2]);
        item.extend_from_slice(&16u16.to_be_bytes());
        item.extend_from_slice(&[0u8; 16]);
        buf.extend_from_slice(&(item.len() as u16).to_be_bytes());
        buf.extend_from_slice(&item);
    }

    let pl_len = (buf.len() - pl - 4) as u32;
    buf[pl..pl + 4].copy_from_slice(&pl_len.to_be_bytes());
    let mark_start = buf.len() as u32;
    buf[12..16].copy_from_slice(&mark_start.to_be_bytes());
    buf.extend_from_slice(&2u32.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes());
    buf
}

// Clip::feed_span is the INPUT to the whole provenance feature, produced in exactly one place;
// every SeamPlan test synthesizes spans by hand, so nothing else checks the producer.
#[test]
fn a_multi_clip_playlist_produces_feed_spans_that_tile_the_feed() {
    let s = Scratch::new("spans");
    let packets = 4096u32;
    let ids: [&[u8; 5]; 3] = [b"00000", b"00001", b"00002"];
    let mut m2ts = vec![0x5Au8; packets as usize * 192];
    for p in m2ts.chunks_mut(192) {
        p[0] = 0x00;
        p[4] = 0x47;
    }
    s.file("BDMV/index.bdmv", &pattern(1, 64));
    s.file("BDMV/PLAYLIST/00000.mpls", &multi_item_mpls(&ids));
    for id in ids {
        let name = std::str::from_utf8(id).unwrap();
        s.file(&format!("BDMV/CLIPINF/{name}.clpi"), &minimal_clpi(packets));
        s.file(&format!("BDMV/STREAM/{name}.m2ts"), &m2ts);
    }

    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    let title = disc.titles.first().expect("the playlist produces a title");
    assert_eq!(title.clips.len(), 3, "all three PlayItems are kept");

    // Every clip must carry a span, or provenance is simply off for this title.
    let spans: Vec<(u64, u64)> = title
        .clips
        .iter()
        .map(|c| c.feed_span.expect("every clip carries a feed span"))
        .collect();

    // They must tile from 0 with no gap and no overlap: `SeamPlan::from_clips`
    // refuses anything else, so a producer that drifts here silently disables
    // the feature rather than failing.
    let mut expect = 0u64;
    for (i, &(start, end)) in spans.iter().enumerate() {
        assert_eq!(
            start,
            expect,
            "clip {i} starts where clip {} ended",
            i.saturating_sub(1)
        );
        assert!(end > start, "clip {i} spans no bytes");
        expect = end;
    }

    // And the tiling must describe the bytes the muxer will actually be fed:
    // the concatenation of every clip's extents.
    let feed_bytes: u64 = title
        .extents
        .iter()
        .map(|e| e.sector_count as u64 * crate::consts::SECTOR_BYTES as u64)
        .sum();
    assert_eq!(
        expect, feed_bytes,
        "the spans must cover exactly the feed, or a byte offset lands in the wrong clip"
    );
}

// ── Disc::read_structure_files (info --share) ───────────────────────────────

/// A Stop during the file reads is a cancellation, not "file missing".
#[test]
fn read_structure_files_propagates_halt() {
    use crate::sector::SectorSource;
    use std::collections::HashSet;

    // Records every LBA read while parsing the filesystem; later reads of any other
    // LBA (the file data) are answered with Halted.
    struct HaltOnData<'a> {
        inner: &'a mut DirImage,
        seen: HashSet<u32>,
        recording: bool,
    }
    impl SectorSource for HaltOnData<'_> {
        fn read_sectors(
            &mut self,
            lba: u32,
            count: u16,
            buf: &mut [u8],
            recovery: bool,
        ) -> crate::error::Result<usize> {
            if self.recording {
                self.seen.extend(lba..lba + count as u32);
            } else if !self.seen.contains(&lba) {
                return Err(crate::error::Error::Halted);
            }
            self.inner.read_sectors(lba, count, buf, recovery)
        }
    }

    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let mut rec = HaltOnData {
        inner: &mut img,
        seen: HashSet::new(),
        recording: true,
    };
    udf::read_filesystem(&mut rec).unwrap();
    rec.recording = false;
    let res = crate::disc::Disc::read_structure_files(&mut rec);
    assert!(
        matches!(res, Err(crate::error::Error::Halted)),
        "got {:?}",
        res.map(|f| f.len())
    );
}

// ── Audit fixes: planning edge cases ────────────────────────────────────────

/// A symlink skipped from the image must not take part in the case-collision check.
#[cfg(unix)]
#[test]
fn a_skipped_symlink_does_not_collide_with_a_same_name_file() {
    let (s, _, _) = bdmv_scratch();
    // The reader trims the leading space, so both names read back as `A.M2TS`.
    s.file("BDMV/STREAM/A.M2TS", b"x");
    std::os::unix::fs::symlink("/nonexistent-target", s.path().join("BDMV/STREAM/ A.M2TS"))
        .unwrap();
    DirImage::open(s.path()).expect("dangling symlink is omitted, not a collision");
}

/// A tree whose metadata exceeds the in-memory ceiling is refused at plan time.
#[test]
fn an_oversized_metadata_footprint_is_refused_at_plan_time() {
    let (s, _, _) = bdmv_scratch();
    for dir in ["BDMV/STREAM", "BDMV/CLIPINF"] {
        for i in 0..17_000 {
            s.file(&format!("{dir}/{i:05}"), b"");
        }
    }
    let err = DirImage::open(s.path()).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_TOO_LARGE, "got {err}");
}

/// A symlink to a directory is omitted, and does not take part in the collision check.
#[cfg(unix)]
#[test]
fn a_directory_symlink_is_omitted_from_the_image() {
    let (s, _, _) = bdmv_scratch();
    s.file("BDMV/STREAM/A.M2TS", b"x");
    s.dir("elsewhere");
    std::os::unix::fs::symlink(
        s.path().join("elsewhere"),
        s.path().join("BDMV/STREAM/ A.M2TS"),
    )
    .unwrap();
    let mut img = DirImage::open(s.path()).expect("a directory link is omitted, not a collision");
    let fs = udf::read_filesystem(&mut img).unwrap();
    let names: Vec<_> = fs
        .find_dir("/BDMV/STREAM")
        .unwrap()
        .entries
        .iter()
        .map(|e| e.name.clone())
        .collect();
    assert_eq!(
        names.iter().filter(|n| n.trim() == "A.M2TS").count(),
        1,
        "{names:?}"
    );
}

/// A directory whose FID list exceeds the UDF reader's cap is refused at plan time, by name.
#[test]
fn an_over_wide_directory_is_refused_at_plan_time() {
    let (s, _, _) = bdmv_scratch();
    for i in 0..24_000 {
        s.file(&format!("BDMV/STREAM/{i:05}"), b"");
    }
    let err = DirImage::open(s.path()).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_FANOUT);
    assert!(err.to_string().contains("/BDMV/STREAM"), "got {err}");
}

/// A truncated IFO is a typed error naming the file.
#[test]
fn a_truncated_ifo_names_the_file() {
    let s = Scratch::new("dvdshort");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &[0u8; 8]);
    let err = DirImage::open(s.path()).unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_PLACEMENT);
    assert!(err.to_string().contains("VTS_01_0.IFO"), "got {err}");
}

/// A file that vanishes after planning names the file.
#[test]
fn a_file_removed_after_planning_names_the_file() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let (lba, sectors) = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap()[0];
    std::fs::remove_file(s.path().join("BDMV/STREAM/00000.m2ts")).unwrap();
    let mut buf = vec![0u8; sectors as usize * SECTOR];
    let err = img
        .read_sectors(lba, sectors as u16, &mut buf, false)
        .unwrap_err();
    assert_eq!(err.code(), crate::error::E_DIR_IMAGE_FILE_CHANGED);
    assert!(err.to_string().contains("00000.m2ts"), "got {err}");
}

// An unplugged or unmounted folder is a lost source, not one changed file; its mount point may
// stay behind, empty.
#[test]
fn a_folder_that_is_gone_is_an_io_error() {
    for emptied in [false, true] {
        let (s, _, _) = bdmv_scratch();
        let mut img = DirImage::open(s.path()).unwrap();
        let fs = udf::read_filesystem(&mut img).unwrap();
        let (lba, sectors) = fs
            .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
            .unwrap()[0];
        std::fs::remove_dir_all(s.path()).unwrap();
        if emptied {
            std::fs::create_dir(s.path()).unwrap();
        }
        let mut buf = vec![0u8; sectors as usize * SECTOR];
        let got = img.read_sectors(lba, sectors as u16, &mut buf, false);
        assert!(matches!(got, Err(Error::IoError { .. })), "{got:?}");
    }
}

/// UDF reserves Unique IDs 1-15; only the root may be below 16.
#[test]
fn synthesized_unique_ids_avoid_the_reserved_range() {
    let (s, _, _) = bdmv_scratch();
    let plan = layout::plan(s.path()).unwrap();
    fn check(d: &layout::DirNode, is_root: bool, ids: &mut Vec<u64>) {
        ids.push(d.unique_id);
        if is_root {
            assert_eq!(d.unique_id, 0);
        } else {
            assert!(d.unique_id >= 16, "dir uid {}", d.unique_id);
        }
        for f in &d.files {
            ids.push(f.unique_id);
            assert!(f.unique_id >= 16, "file uid {}", f.unique_id);
        }
        for s in &d.dirs {
            check(s, false, ids);
        }
    }
    let mut ids = Vec::new();
    check(&plan.root, true, &mut ids);
    let distinct: std::collections::HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(distinct.len(), ids.len(), "{ids:?}");
    assert!(ids.iter().all(|&id| id < plan.next_unique_id), "{ids:?}");
}

/// A non-ASCII folder name must read back from the UDF exactly as `volume_id()` reports it.
#[test]
fn a_non_ascii_volume_id_matches_what_the_reader_sees() {
    let base = Scratch::new("vol");
    let name = "Am\u{e9}lie (2001) Blu-ray \u{1F600}\u{1F600}";
    base.file(&format!("{name}/BDMV/index.bdmv"), &pattern(1, 16));
    base.file(&format!("{name}/BDMV/STREAM/00000.m2ts"), &pattern(2, 4096));
    let mut img = DirImage::open(&base.path().join(name)).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    assert_eq!(fs.volume_id, img.volume_id());
    assert!(!fs.volume_id.is_empty() && name.starts_with(&fs.volume_id));

    base.file("MY_DISC/BDMV/index.bdmv", &pattern(1, 16));
    let mut img = DirImage::open(&base.path().join("MY_DISC")).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    assert_eq!(fs.volume_id, "MY_DISC");
}

/// A folder name with an emoji and a trailing space INSIDE the 15-unit cut still matches the reader.
#[test]
fn a_volume_id_cut_inside_emoji_or_space_matches_the_reader() {
    for (tag, name) in [
        ("volemoji", "Film \u{1F600} x"),
        ("volspace", "Cr\u{e8}me br\u{fb}l\u{e9}e 1 x"),
    ] {
        let base = Scratch::new(tag);
        base.file(&format!("{name}/BDMV/index.bdmv"), &pattern(1, 16));
        base.file(&format!("{name}/BDMV/STREAM/00000.m2ts"), &pattern(2, 4096));
        let mut img = DirImage::open(&base.path().join(name)).unwrap();
        let fs = udf::read_filesystem(&mut img).unwrap();
        assert_eq!(fs.volume_id, img.volume_id(), "{name}");
        assert!(!fs.volume_id.is_empty() && name.starts_with(&fs.volume_id));
    }
}

/// An unreadable (not vanished) file keeps its IoError so engine retry logic still sees it.
#[cfg(unix)]
#[test]
fn an_unreadable_file_is_an_io_error_not_file_changed() {
    use std::os::unix::fs::PermissionsExt;
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let (lba, sectors) = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap()[0];
    let p = s.path().join("BDMV/STREAM/00000.m2ts");
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&p).is_ok() {
        return; // running as root: permissions not enforced
    }
    let mut buf = vec![0u8; sectors as usize * SECTOR];
    let err = img
        .read_sectors(lba, sectors as u16, &mut buf, false)
        .unwrap_err();
    assert!(
        matches!(err, crate::error::Error::IoError { .. }),
        "expected IoError, got {err:?}"
    );
}

/// An unreadable IFO is an IoError; only a short one is a placement error.
#[cfg(unix)]
#[test]
fn an_unreadable_ifo_is_an_io_error_not_placement() {
    use std::os::unix::fs::PermissionsExt;
    let s = Scratch::new("dvdperm");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vec![0u8; SECTOR]);
    let p = s.path().join("VIDEO_TS/VTS_01_0.IFO");
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&p).is_ok() {
        return; // running as root: permissions not enforced
    }
    let err = DirImage::open(s.path()).unwrap_err();
    assert!(
        matches!(err, crate::error::Error::IoError { .. }),
        "expected IoError, got {err:?}"
    );
}

// Two IFOs that parse to the same title-set group (VTS_01_0 vs VTS_1_0) must be refused, or the
// second's constraint silently overwrites the first's.
#[test]
fn duplicate_group_ifos_are_refused() {
    let s = Scratch::new("dvddup");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 0));
    s.file("VIDEO_TS/VTS_1_0.IFO", &vts_ifo(SECTOR, 0, 0));
    let err = DirImage::open(s.path()).expect_err("duplicate title-set IFOs");
    assert!(
        matches!(err, crate::error::Error::DirNameCollision { .. }),
        "expected DirNameCollision, got {err:?}"
    );
}

// VIDEO_TS.IFO's 0xC0 points at the VMG menu VOB; it must land exactly there.
#[test]
fn vmg_menu_vob_lands_at_the_ifo_0xc0_offset() {
    let s = Scratch::new("dvdvmg");
    let mut vmg = vec![0u8; SECTOR];
    vmg[0..12].copy_from_slice(b"DVDVIDEO-VMG");
    vmg[0xC0..0xC4].copy_from_slice(&5u32.to_be_bytes());
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vmg);
    s.file("VIDEO_TS/VIDEO_TS.VOB", &pattern(4, SECTOR));
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let ifo = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VIDEO_TS.IFO")
        .unwrap();
    let vob = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VIDEO_TS.VOB")
        .unwrap();
    assert_eq!(vob, ifo + 5, "VMG menu VOB must sit at IFO + 0xC0");
}

fn ifo_folder(tag: &str) -> Scratch {
    let s = Scratch::new(tag);
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));
    s
}

fn ifo_lba(img: &mut DirImage) -> u32 {
    let fs = udf::read_filesystem(img).unwrap();
    fs.file_start_lba(img, "/VIDEO_TS/VTS_01_0.IFO").unwrap()
}

// An IFO rewritten in place with the same size but a new mtime must be refused at read time.
#[test]
fn an_ifo_with_a_changed_mtime_is_refused_on_read() {
    let s = ifo_folder("mtime");
    let mut img = DirImage::open(s.path()).unwrap();
    let lba = ifo_lba(&mut img);
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(s.path().join("VIDEO_TS/VTS_01_0.IFO"))
        .unwrap();
    let t = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
    f.set_modified(t).unwrap();
    let mut buf = vec![0u8; SECTOR];
    let err = img.read_sectors(lba, 1, &mut buf, false).unwrap_err();
    assert!(
        matches!(err, crate::error::Error::DirImageFileChanged { .. }),
        "expected DirImageFileChanged, got {err:?}"
    );
}

// A file that shrinks after its handle is open surfaces as DirImageFileChanged via fill's EOF arm.
#[test]
fn a_file_truncated_after_open_is_reported_as_changed() {
    let s = ifo_folder("shrink");
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let vob = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap();
    let mut buf = vec![0u8; SECTOR];
    img.read_sectors(vob, 1, &mut buf, false).unwrap();
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(s.path().join("VIDEO_TS/VTS_01_1.VOB"))
        .unwrap();
    f.set_len(10).unwrap();
    let err = img.read_sectors(vob, 1, &mut buf, false).unwrap_err();
    assert!(
        matches!(err, crate::error::Error::DirImageFileChanged { .. }),
        "expected DirImageFileChanged, got {err:?}"
    );
}

// Independently verify every assembled descriptor's tag (checksum, CRC, CRC length, location),
// including the FIDs of a directory large enough to span several blocks.
#[test]
fn every_assembled_descriptor_has_a_valid_tag() {
    let s = Scratch::new("tags");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));
    for i in 0..150 {
        s.file(&format!("EXTRA/a_rather_long_file_name_{i:04}.bin"), b"x");
    }
    let img = DirImage::open(s.path()).unwrap();

    let check = |sec: &[u8], at: usize, len: usize, want_loc: u32, what: &str| {
        let t = &sec[at..at + 16];
        let sum = t
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 4)
            .fold(0u8, |a, (_, b)| a.wrapping_add(*b));
        assert_eq!(t[4], sum, "{what}: checksum");
        let crc_len = u16::from_le_bytes([t[10], t[11]]) as usize;
        assert_eq!(crc_len, len - 16, "{what}: CRC length");
        let crc = u16::from_le_bytes([t[8], t[9]]);
        let mut c = 0u16;
        for &b in &sec[at + 16..at + 16 + crc_len] {
            c ^= (b as u16) << 8;
            for _ in 0..8 {
                c = if c & 0x8000 != 0 {
                    (c << 1) ^ 0x1021
                } else {
                    c << 1
                };
            }
        }
        assert_eq!(crc, c, "{what}: CRC");
        let loc = u32::from_le_bytes([t[12], t[13], t[14], t[15]]);
        assert_eq!(loc, want_loc, "{what}: location");
    };

    // The File Set Descriptor sits at partition block 0, which fixes the partition start.
    let part_start = *img
        .meta
        .iter()
        .find(|(_, s)| u16::from_le_bytes([s[0], s[1]]) == 256)
        .expect("file set descriptor")
        .0;
    let mut dirs_seen = 0;
    let mut multi_block_dir = false;
    for (&lba, sec) in &img.meta {
        let sec: &[u8] = &sec[..];
        let id = u16::from_le_bytes([sec[0], sec[1]]);
        // Directory-data blocks can begin mid-descriptor; only descriptors are tagged here.
        if lba > part_start && !matches!(id, 8 | 256 | 261) {
            continue;
        }
        match id {
            // The partition's own terminating descriptor is partition-relative.
            8 if lba > part_start => check(sec, 0, 512, lba - part_start, "partition terminator"),
            1 | 2 | 4 | 5 | 6 | 7 | 8 | 9 => {
                // Length is recoverable from the tag itself; volume-space tags are absolute.
                let len = u16::from_le_bytes([sec[10], sec[11]]) as usize + 16;
                check(sec, 0, len, lba, &format!("VDS tag {id} @ {lba}"));
            }
            256 => check(sec, 0, 512, lba - part_start, "file set"),
            261 => {
                let l_ad = u32::from_le_bytes([sec[172], sec[173], sec[174], sec[175]]) as usize;
                check(sec, 0, 176 + l_ad, lba - part_start, "file entry");
                if sec[27] != 4 {
                    continue;
                }
                dirs_seen += 1;
                let len =
                    u32::from_le_bytes([sec[176], sec[177], sec[178], sec[179]]) & 0x3FFF_FFFF;
                let blk = u32::from_le_bytes([sec[180], sec[181], sec[182], sec[183]]);
                multi_block_dir |= len as usize > SECTOR;
                let mut data = Vec::new();
                for b in 0..(len as usize).div_ceil(SECTOR) {
                    data.extend_from_slice(&img.meta[&(part_start + blk + b as u32)][..]);
                }
                let mut pos = 0usize;
                while pos < len as usize {
                    let l_fi = data[pos + 19] as usize;
                    let l_iu = u16::from_le_bytes([data[pos + 36], data[pos + 37]]) as usize;
                    // The checksum covers the padding (ECMA-167 4/14.4.9).
                    let len = (38 + l_iu + l_fi).div_ceil(4) * 4;
                    assert_eq!(u16::from_le_bytes([data[pos], data[pos + 1]]), 257);
                    check(
                        &data,
                        pos,
                        len,
                        blk + (pos / SECTOR) as u32,
                        &format!("FID @ dir byte {pos}"),
                    );
                    pos += len;
                }
            }
            _ => {}
        }
    }
    assert!(
        dirs_seen >= 3,
        "expected several directories, saw {dirs_seen}"
    );
    assert!(
        multi_block_dir,
        "fixture must include a multi-block directory"
    );
}

// No up-front memset: a buffer full of stale bytes reads back exactly as a zeroed one, so every
// metadata sector, file tail, in-range gap and past-capacity tail is written by the read.
#[test]
fn a_read_writes_every_sector_whatever_the_buffer_held() {
    let s = Scratch::new("stale");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 64));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(9, 3 * SECTOR + 100));
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    let read = |img: &mut DirImage, lba: u32, count: u16, fill: u8| {
        let mut buf = vec![fill; count as usize * SECTOR];
        assert_eq!(
            img.read_sectors(lba, count, &mut buf, false).unwrap(),
            buf.len()
        );
        buf
    };
    // The whole image, then a window that runs past capacity.
    let whole = read(&mut img, 0, cap as u16, 0x00);
    assert!(read(&mut img, 0, cap as u16, 0xEE) == whole);
    let tail = read(&mut img, cap - 2, 6, 0xEE);
    assert!(tail[..2 * SECTOR] == whole[(cap as usize - 2) * SECTOR..]);
    assert!(
        tail[2 * SECTOR..].iter().all(|&b| b == 0),
        "past capacity reads as zeros"
    );
    // The VOB's last sector: 100 bytes of the file, then zero padding.
    let fs = udf::read_filesystem(&mut img).unwrap();
    let vob = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap();
    let last = read(&mut img, vob + 3, 1, 0xEE);
    assert_eq!(last[..100], pattern(9, 3 * SECTOR + 100)[3 * SECTOR..]);
    assert!(
        last[100..].iter().all(|&b| b == 0),
        "the file's tail is zero-padded"
    );
    // An in-range gap inside the VTS hole.
    let ifo = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_0.IFO")
        .unwrap();
    assert!(read(&mut img, ifo + 10, 2, 0xEE).iter().all(|&b| b == 0));
}

// A read at the top of the LBA space stops at the wrap and zero-fills what it cannot address.
#[test]
fn a_read_that_would_wrap_the_lba_space_zero_fills_its_rest() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    // A wrapped read would reach the volume recognition sequence at sector 16.
    let mut vrs = vec![0u8; SECTOR];
    img.read_sectors(16, 1, &mut vrs, false).unwrap();
    assert!(vrs.iter().any(|&b| b != 0));
    img.total_sectors = u32::MAX;
    let mut buf = vec![0xEEu8; 20 * SECTOR];
    assert_eq!(
        img.read_sectors(u32::MAX - 1, 20, &mut buf, false).unwrap(),
        buf.len()
    );
    assert!(buf.iter().all(|&b| b == 0));
}

// A stream-sized read of a large file still returns its bytes when it also asks the OS to
// read ahead the next window.
#[test]
fn a_large_read_with_readahead_returns_the_files_bytes() {
    let s = Scratch::new("readahead");
    let big = pattern(4, 2 * PREFETCH_MIN_BYTES + 3000);
    s.file("BDMV/index.bdmv", &pattern(1, 100));
    s.file("BDMV/PLAYLIST/00000.mpls", &pattern(3, 300));
    s.file("BDMV/CLIPINF/00000.clpi", &pattern(5, 700));
    s.file("BDMV/STREAM/00000.m2ts", &big);
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let (lba, sectors) = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap()[0];
    let first = (PREFETCH_MIN_BYTES / SECTOR) as u32 + 1;
    let mut buf = vec![0xEEu8; sectors as usize * SECTOR];
    let (head, rest) = buf.split_at_mut(first as usize * SECTOR);
    img.read_sectors(lba, first as u16, head, false).unwrap();
    img.read_sectors(lba + first, (sectors - first) as u16, rest, false)
        .unwrap();
    assert!(buf[..big.len()] == big[..]);
    assert!(buf[big.len()..].iter().all(|&b| b == 0));
}

#[cfg(unix)]
#[test]
fn a_file_that_cannot_be_opened_is_named_in_the_log() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let (lba, _) = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap()[0];
    // A link to itself cannot be opened, whoever runs the test.
    let p = s.path().join("BDMV/STREAM/00000.m2ts");
    std::fs::remove_file(&p).unwrap();
    std::os::unix::fs::symlink(&p, &p).unwrap();
    let mut buf = vec![0u8; SECTOR];
    let (got, events) = crate::testlog::capture(|| {
        let first = img.read_sectors(lba, 1, &mut buf, false);
        (first, img.read_sectors(lba, 1, &mut buf, false))
    });
    assert!(
        matches!(got.0, Err(crate::error::Error::IoError { .. })),
        "{got:?}"
    );
    assert!(
        matches!(got.1, Err(crate::error::Error::IoError { .. })),
        "{got:?}"
    );
    let warns = events.iter().filter(|e| {
        e.level == tracing::Level::WARN && e.field("path") == Some("/BDMV/STREAM/00000.m2ts")
    });
    assert_eq!(warns.count(), 1, "{events:?}");
}

#[test]
fn a_missing_title_vob_part_leaves_a_hole() {
    // The longest VOB part, in sectors.
    const PART: u32 = 524_288;
    let s = Scratch::new("dvdhole");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, 3 * SECTOR));
    s.file("VIDEO_TS/VTS_01_3.VOB", &pattern(3, SECTOR));
    s.file("VIDEO_TS/VTS_02_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_02_1.VOB", &pattern(5, SECTOR));
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let at = |img: &mut DirImage, name: &str| {
        fs.file_start_lba(img, &format!("/VIDEO_TS/{name}"))
            .unwrap()
    };
    let first = at(&mut img, "VTS_01_1.VOB");
    assert_eq!(first, at(&mut img, "VTS_01_0.IFO") + 1);
    let mut buf = vec![0xEEu8; SECTOR];
    img.read_sectors(first + 3, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "the hole reads as blank");
    assert_eq!(at(&mut img, "VTS_01_3.VOB"), first + 3 + PART + 1);
    assert_eq!(
        at(&mut img, "VTS_02_1.VOB"),
        at(&mut img, "VTS_02_0.IFO") + 1
    );

    // A missing first part: nothing may sit where the IFO points.
    let s = Scratch::new("dvdnofirst");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_01_2.VOB", &pattern(2, SECTOR));
    let mut img = DirImage::open(s.path()).unwrap();
    let lba = ifo_lba(&mut img);
    img.read_sectors(lba + 1, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "the hole reads as blank");
}

#[test]
fn a_damaged_ifo_places_vobs_by_its_backup() {
    let s = Scratch::new("dvdbup");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.BUP", &vts_ifo(SECTOR, 0, 64));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));
    let mut img = DirImage::open(s.path()).unwrap();
    let ifo = ifo_lba(&mut img);
    let fs = udf::read_filesystem(&mut img).unwrap();
    let vob = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap();
    assert_eq!(vob, ifo + 64);
}

#[test]
fn a_wild_title_offset_does_not_refuse_a_folder_missing_its_first_vob_part() {
    let s = Scratch::new("dvdwild");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &vts_ifo(SECTOR, 0, u32::MAX));
    s.file("VIDEO_TS/VTS_01_2.VOB", &pattern(2, SECTOR));
    DirImage::open(s.path()).expect("open");
}

// An IFO whose title set ends `last` sectors past it (VTSI_MAT 0x0C; 0x1C stays 0).
fn sized_ifo(title: u32, last: u32) -> Vec<u8> {
    let mut v = vts_ifo(SECTOR, 0, title);
    v[0x0C..0x10].copy_from_slice(&last.to_be_bytes());
    v
}

// Title set 1 (`VTS_01_1.VOB` of `vob` sectors, none for 0; its BUP with `bup`), then set 2.
fn two_title_sets(tag: &str, last: u32, vob: usize, bup: bool) -> Scratch {
    let s = Scratch::new(tag);
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &sized_ifo(1, last));
    if vob > 0 {
        s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, vob * SECTOR));
    }
    if bup {
        s.file("VIDEO_TS/VTS_01_0.BUP", &sized_ifo(1, last));
    }
    s.file("VIDEO_TS/VTS_02_0.IFO", &vts_ifo(SECTOR, 0, 1));
    s.file("VIDEO_TS/VTS_02_1.VOB", &pattern(5, SECTOR));
    s
}

// Sectors from `VTS_01_0.IFO` to `VIDEO_TS/<name>`.
fn past_ifo(img: &mut DirImage, name: &str) -> u32 {
    let ifo = ifo_lba(img);
    let fs = udf::read_filesystem(img).unwrap();
    let at = fs
        .file_start_lba(img, &format!("/VIDEO_TS/{name}"))
        .unwrap();
    at - ifo
}

fn short_set_warnings(events: &[crate::testlog::CapturedEvent]) -> usize {
    events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("shorter than its IFO"))
        .count()
}

#[test]
fn a_missing_last_vob_part_leaves_a_hole() {
    for (vob, bup) in [(3, true), (3, false), (0, true)] {
        let s = two_title_sets("dvdlast", 99, vob, bup);
        let (img, events) = crate::testlog::capture(|| DirImage::open(s.path()));
        let mut img = img.unwrap();
        let next = if bup { "VTS_01_0.BUP" } else { "VTS_02_0.IFO" };
        assert_eq!(past_ifo(&mut img, next), 99, "{vob} sectors, bup {bup}");
        let mut buf = vec![0xEEu8; SECTOR];
        let ifo = ifo_lba(&mut img);
        img.read_sectors(ifo + 4, 1, &mut buf, false).unwrap();
        assert!(buf.iter().all(|&b| b == 0), "the hole reads as blank");
        assert_eq!(short_set_warnings(&events), 1, "{events:?}");
    }
}

// An authoring tool pads before the BUP: the BUP stays where the IFO puts it, quietly.
#[test]
fn padding_before_the_backup_is_kept() {
    let s = two_title_sets("dvdpad", 17, 8, true);
    let (img, events) = crate::testlog::capture(|| DirImage::open(s.path()));
    let mut img = img.unwrap();
    assert_eq!(past_ifo(&mut img, "VTS_01_0.BUP"), 17);
    assert_eq!(short_set_warnings(&events), 0, "{events:?}");
}

#[test]
fn an_empty_ifo_places_vobs_by_its_backup() {
    let s = Scratch::new("dvdempty");
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &[]);
    s.file("VIDEO_TS/VTS_01_0.BUP", &vts_ifo(SECTOR, 0, 64));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, SECTOR));
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    // An empty file has no sector of its own: measure from the file before it.
    let vmg = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VIDEO_TS.IFO")
        .unwrap();
    let vob = fs
        .file_start_lba(&mut img, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap();
    assert_eq!(vob, vmg + 1 + 64);
}

#[test]
fn a_whole_title_set_is_packed_without_a_hole() {
    let s = two_title_sets("dvdwhole", 9, 8, true);
    let mut img = DirImage::open(s.path()).unwrap();
    assert_eq!(past_ifo(&mut img, "VTS_01_0.BUP"), 9);
}

#[test]
fn a_wild_set_end_does_not_refuse_a_folder() {
    let s = two_title_sets("dvdwildend", u32::MAX, 1, true);
    let mut img = DirImage::open(s.path()).unwrap();
    assert_eq!(past_ifo(&mut img, "VTS_01_0.BUP"), 2);
}

// A file that opens and then fails to read is named in the log, once as a warning.
#[test]
fn a_failed_read_names_the_file_once() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let fs = udf::read_filesystem(&mut img).unwrap();
    let (lba, sectors) = fs
        .file_extents(&mut img, "/BDMV/STREAM/00000.m2ts")
        .unwrap()[0];
    let idx = img
        .files
        .iter()
        .position(|f| f.disc_path.ends_with("00000.m2ts"))
        .unwrap();
    // A write-only handle in the cache: every read through it fails.
    let handle = std::fs::OpenOptions::new()
        .write(true)
        .open(s.path().join("BDMV/STREAM/00000.m2ts"))
        .unwrap();
    img.open.insert(0, (idx, handle));

    let mut buf = vec![0u8; sectors as usize * SECTOR];
    let (got, events) = crate::testlog::capture(|| {
        [(); 2].map(|()| img.read_sectors(lba, sectors as u16, &mut buf, false))
    });
    for r in got {
        assert!(matches!(r, Err(Error::IoError { .. })), "{r:?}");
    }
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "freemkv::dirimage")
        .collect();
    assert_eq!(warns.len(), 1, "{events:?}");
    assert!(
        warns[0]
            .field("path")
            .is_some_and(|p| p.ends_with("00000.m2ts")),
        "{events:?}"
    );
}

// A title set whose second VOB part carries `nav` in sector 5, with the first part cut to
// `first` sectors.
fn cut_part_set(tag: &str, nav: bool, first: usize) -> Scratch {
    let s = Scratch::new(tag);
    let mut second = pattern(2, 100 * SECTOR);
    if nav {
        let pack = &mut second[5 * SECTOR..6 * SECTOR];
        pack[..4].copy_from_slice(&[0, 0, 1, 0xBA]);
        pack[0x400..0x404].copy_from_slice(&[0, 0, 1, 0xBF]);
        pack[0x406] = 0x01;
        // Its own sector within the set's title VOBs.
        pack[0x40B..0x40F].copy_from_slice(&105u32.to_be_bytes());
    }
    s.file("VIDEO_TS/VIDEO_TS.IFO", &vec![0u8; SECTOR]);
    s.file("VIDEO_TS/VTS_01_0.IFO", &sized_ifo(1, 201));
    s.file("VIDEO_TS/VTS_01_1.VOB", &pattern(1, first * SECTOR));
    s.file("VIDEO_TS/VTS_01_2.VOB", &second);
    s.file("VIDEO_TS/VTS_01_0.BUP", &sized_ifo(1, 201));
    s
}

#[test]
fn a_cut_vob_part_does_not_move_the_next_one() {
    let s = cut_part_set("dvdcut", true, 3);
    let mut img = DirImage::open(s.path()).unwrap();
    assert_eq!(past_ifo(&mut img, "VTS_01_2.VOB"), 101);
    let mut buf = vec![0xEEu8; SECTOR];
    let ifo = ifo_lba(&mut img);
    img.read_sectors(ifo + 50, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "the cut reads as blank");
    assert_eq!(past_ifo(&mut img, "VTS_01_0.BUP"), 201);

    // With no navigation pack the part stays where it was, and the log names it.
    let s = cut_part_set("dvdcutnonav", false, 3);
    let (img, events) = crate::testlog::capture(|| DirImage::open(s.path()));
    let mut img = img.unwrap();
    assert_eq!(past_ifo(&mut img, "VTS_01_2.VOB"), 4);
    let named = events.iter().filter(|e| {
        e.level == tracing::Level::WARN && e.field("path") == Some("/VIDEO_TS/VTS_01_2.VOB")
    });
    assert_eq!(named.count(), 1, "{events:?}");
}

#[test]
fn a_folder_opened_by_a_dot_path_keeps_its_name() {
    let s = Scratch::new("dotpath");
    s.file("MY_MOVIE/BDMV/index.bdmv", b"INDX0200");
    let img = DirImage::open(&s.path().join("MY_MOVIE/BDMV/..")).unwrap();
    assert_eq!(img.volume_id(), "MY_MOVIE");
}

// A cut small enough to pass for padding still moves the next part, when its pack says so.
#[test]
fn a_part_cut_within_the_padding_does_not_move_the_next_one() {
    let s = cut_part_set("dvdcutpad", true, 80);
    let mut img = DirImage::open(s.path()).unwrap();
    assert_eq!(past_ifo(&mut img, "VTS_01_2.VOB"), 101);
}
