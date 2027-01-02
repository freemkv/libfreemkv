use crate::fixture::{FaultyDisc, MemDisc, PART_START, dir, file_ads, file_with, mount};
use crate::{Error, Fault, File, Image, SectorRead, read_filesystem};
use std::io::{Cursor, ErrorKind, Read, Seek, SeekFrom};

// Bytes of which no two sectors are alike.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i / 7 + i / 2048) as u8).collect()
}

// `/F` is in three runs, the second one never recorded; `/E` is in its File Entry.
fn disc() -> (MemDisc, Vec<u8>) {
    let ads = [(500, 4096), (600, 4096), (700, 3000)];
    let files = vec![
        file_ads("F", 20, &ads, false),
        file_ads("E", 21, &[], false),
    ];
    let (mut disc, _) = mount(&dir("", 10, files, vec![]));
    let mut data = pattern(4096 + 4096 + 3000);
    data[4096..8192].fill(0);
    disc.put_bytes(PART_START + 500, &data[..4096]);
    disc.put_bytes(PART_START + 600, &[0xEE; 4096]);
    disc.put_bytes(PART_START + 700, &data[8192..]);
    let mut fe = crate::fixture::build_file_icb_ads(&ads, false);
    fe[224..228].copy_from_slice(&((1u32 << 30) | 4096).to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    let mut fe = [0u8; 2048];
    fe[0..2].copy_from_slice(&266u16.to_le_bytes());
    fe[34] = 3;
    fe[56..64].copy_from_slice(&5u64.to_le_bytes());
    fe[212..216].copy_from_slice(&5u32.to_le_bytes());
    fe[216..221].copy_from_slice(b"hello");
    disc.put_bytes(PART_START + 21, &fe);
    (disc, data)
}

// The disc as the bytes of an image.
fn image(disc: &mut MemDisc) -> Vec<u8> {
    let mut bytes = vec![0; 3000 * 2048];
    disc.read_sectors(0, &mut bytes, true).expect("image");
    bytes
}

fn read_at<R: SectorRead>(file: &mut File<'_, R>, at: u64, len: usize) -> Vec<u8> {
    file.seek(SeekFrom::Start(at)).expect("seek");
    let mut buf = vec![0; len];
    file.read_exact(&mut buf).expect("read");
    buf
}

#[test]
fn a_file_reads_as_read_file_gives_it() {
    let (mut disc, data) = disc();
    let fs = read_filesystem(&mut disc).expect("mount");
    for (path, want) in [("/F", &data[..]), ("/E", b"hello")] {
        assert_eq!(fs.read_file(&mut disc, path).expect("read_file"), want);
        let mut got = Vec::new();
        let mut file = fs.open(&mut disc, path).expect("open");
        file.read_to_end(&mut got).expect("read");
        assert_eq!(got, want, "{path}");
        assert_eq!(file.read(&mut [0; 8]).expect("end"), 0);
    }
}

#[test]
fn a_file_reads_from_any_place() {
    let (mut disc, data) = disc();
    let fs = read_filesystem(&mut disc).expect("mount");
    let mut file = fs.open(&mut disc, "/f").expect("open");
    for at in [0, 1, 2047, 2048, 4000, 4096, 6000, 8191, 8192, 10_000] {
        for len in [1, 40, 2048, 3000, 6000] {
            let len = len.min(data.len() - at);
            assert_eq!(
                read_at(&mut file, at as u64, len),
                data[at..at + len],
                "{len} at {at}"
            );
        }
    }
    let mut file = fs.open(&mut disc, "/E").expect("open");
    assert_eq!(read_at(&mut file, 1, 3), b"ell");
}

#[test]
fn a_seek_goes_from_each_end_and_not_before_the_start() {
    let (mut disc, data) = disc();
    let fs = read_filesystem(&mut disc).expect("mount");
    let mut file = fs.open(&mut disc, "/F").expect("open");
    let size = data.len() as u64;
    assert_eq!(file.seek(SeekFrom::End(-10)).expect("end"), size - 10);
    assert_eq!(file.seek(SeekFrom::Current(4)).expect("current"), size - 6);
    let err = file
        .seek(SeekFrom::End(-1 - size as i64))
        .expect_err("before");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert_eq!(file.stream_position().expect("unmoved"), size - 6);
    file.seek(SeekFrom::Start(size + 1)).expect("past the end");
    assert_eq!(file.read(&mut [0; 8]).expect("nothing there"), 0);
}

#[test]
fn small_reads_share_one_sector_and_a_large_one_is_one_request() {
    let (disc, _) = disc();
    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    let from = src.reads.len();
    let mut file = fs.open(&mut src, "/F").expect("open");
    for at in 0..20 {
        read_at(&mut file, at * 100, 100);
    }
    read_at(&mut file, 0, 4096);
    let first = PART_START + 500;
    let data: Vec<u32> = src.reads[from..]
        .iter()
        .copied()
        .filter(|&l| l >= first)
        .collect();
    assert_eq!(data, [first, first]);
}

#[test]
fn the_end_of_a_file_comes_in_one_request_when_there_is_room_for_its_last_sector() {
    let (disc, data) = disc();
    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    let from = src.reads.len();
    let mut file = fs.open(&mut src, "/F").expect("open");
    file.seek(SeekFrom::Start(8192)).expect("seek");
    let mut buf = [0; 3 * 2048];
    assert_eq!(file.read(&mut buf).expect("read"), 3000);
    assert_eq!(buf[..3000], data[8192..]);
    assert_eq!(file.read(&mut buf).expect("end"), 0);
    let run = PART_START + 700;
    let asked = src.reads[from..].iter().filter(|&&l| l >= run);
    assert_eq!(asked.collect::<Vec<_>>(), [&run]);
}

#[test]
fn a_failed_read_is_passed_on_and_what_was_held_is_not_served_for_it() {
    let (disc, data) = disc();
    let mut src = FaultyDisc::new(disc, &[PART_START + 501], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    let mut file = fs.open(&mut src, "/F").expect("open");
    assert_eq!(read_at(&mut file, 0, 10), data[..10]);
    file.seek(SeekFrom::Start(2050)).expect("seek");
    for _ in 0..2 {
        assert!(file.read(&mut [0; 10]).is_err());
    }
    assert_eq!(read_at(&mut file, 0, 10), data[..10]);
}

#[test]
fn a_file_whose_extents_hold_less_than_its_size_does_not_open() {
    let (mut disc, _) = disc();
    let mut fe = crate::fixture::build_file_icb_ads(&[(500, 4096)], false);
    fe[56..64].copy_from_slice(&5000u64.to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let got = fs.open(&mut disc, "/F").map(|_| ());
    assert!(
        matches!(got, Err(Error::Damaged { lba }) if lba == PART_START + 20),
        "{got:?}"
    );
    let got = fs.open(&mut disc, "/none").map(|_| ());
    assert!(matches!(got, Err(Error::NotFound { .. })), "{got:?}");
}

#[test]
fn an_image_mounts_from_anything_that_reads_and_seeks() {
    let contents = pattern(5000);
    let file = file_with("F", 20, 500, contents.clone(), true);
    let (mut disc, _) = mount(&dir("", 10, vec![file], vec![]));
    let mut image = Image::new(Cursor::new(image(&mut disc))).expect("image");
    assert_eq!(image.capacity_sectors(), 3000);
    let fs = read_filesystem(&mut image).expect("mount");
    assert_eq!(fs.read_file(&mut image, "/F").expect("read"), contents);
    let mut file = fs.open(&mut image, "/F").expect("open");
    assert_eq!(read_at(&mut file, 2000, 3000), contents[2000..]);
}

// A cut-off image answers a read past its end with fewer bytes, which is damage.
#[test]
fn an_image_that_ends_early_is_damaged_there() {
    let file = file_with("F", 20, 500, pattern(5000), true);
    let (mut disc, _) = mount(&dir("", 10, vec![file], vec![]));
    let mut bytes = image(&mut disc);
    bytes.truncate((PART_START as usize + 501) * 2048 + 100);
    let mut image = Image::new(Cursor::new(bytes)).expect("image");
    let mut two = [0; 4096];
    let got = image.read_sectors(PART_START + 501, &mut two, true);
    assert_eq!(got.expect("short"), 100);
    let fs = read_filesystem(&mut image).expect("mount");
    let got = fs.read_file(&mut image, "/F");
    assert!(
        matches!(got, Err(Error::Damaged { lba }) if lba == PART_START + 501),
        "{got:?}"
    );
}

#[test]
fn an_error_says_what_is_wrong_and_keeps_its_cause() {
    use std::error::Error as _;
    let e = Error::Read(std::io::Error::other("cable"));
    assert_eq!(e.to_string(), "read failed: cable");
    assert!(e.source().is_some());
    assert_eq!(Error::Damaged { lba: 7 }.to_string(), "sector 7 is damaged");
    assert!(Error::NotUdf.source().is_none());
}
