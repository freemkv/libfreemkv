use super::*;

const PATHS: [&str; 2] = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];

type Read = Result<Vec<u8>, Unread<&'static str>>;

// What comes of `reads`, one for each of `paths`, and how many of them were made.
fn first(paths: &[&str], reads: &[Read]) -> (Result<Vec<u8>, Option<&'static str>>, usize) {
    let mut made = 0;
    let got = read_first(paths, |path| {
        assert_eq!(path, paths[made]);
        made += 1;
        reads[made - 1].clone()
    });
    (got, made)
}

// A file of whole sectors, each filled with one byte.
fn sectors(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().flat_map(|&b| [b; SECTOR_BYTES]).collect()
}

#[test]
fn the_first_whole_file_is_read() {
    // Zeros at the end are padding.
    let whole = Ok(sectors(&[1, 0, 0]));
    let other = Ok(vec![7]);
    let after = |read: Read| first(&PATHS, &[read, other.clone()]);
    assert_eq!(after(whole.clone()), (Ok(sectors(&[1, 0, 0])), 1));
    for lost in [
        Err(Unread::Missing),
        Err(Unread::Sector("sector")),
        Err(Unread::Source("source")),
        Ok(sectors(&[0, 1])),
        Ok(sectors(&[1, 0, 1])),
    ] {
        assert_eq!(after(lost), (Ok(vec![7]), 2));
    }
    for end in [Unread::Other("end"), Unread::Ended("end")] {
        assert_eq!(after(Err(end)), (Err(Some("end")), 1));
    }
}

#[test]
fn a_damaged_file_is_better_than_none() {
    let (blank, holed) = (sectors(&[0, 1]), sectors(&[1, 0, 1]));
    for file in [&blank, &holed] {
        for lost in [
            Err(Unread::Missing),
            Err(Unread::Sector("sector")),
            Err(Unread::Other("other")),
            Ok(blank.clone()),
        ] {
            let got = first(&PATHS, &[Ok(file.clone()), lost]);
            assert_eq!(got, (Ok(file.clone()), 2));
        }
        let end = Err(Unread::Ended("end"));
        let got = first(&PATHS, &[Ok(file.clone()), end]);
        assert_eq!(got, (Err(Some("end")), 2));
    }
    // A source that fails may have the blank sectors made up.
    let failed = Err(Unread::Source("source"));
    let got = first(&PATHS, &[Ok(blank), failed.clone()]);
    assert_eq!(got.0, Err(Some("source")));
    assert_eq!(first(&PATHS, &[Ok(holed.clone()), failed]).0, Ok(holed));
}

#[test]
fn the_error_that_says_most_is_returned() {
    let (missing, sector) = (Err(Unread::Missing), Err(Unread::Sector("sector")));
    let source = Err(Unread::Source("source"));
    let error = |a: &Read, b: &Read| first(&PATHS, &[a.clone(), b.clone()]).0.expect_err("none");
    assert_eq!(error(&missing, &missing), None);
    assert_eq!(error(&sector, &missing), Some("sector"));
    assert_eq!(error(&source, &sector), Some("source"));
    assert_eq!(error(&sector, &source), Some("source"));
}

#[test]
fn a_lost_sector_does_not_bring_in_another_file() {
    let holed = sectors(&[1, 0, 1]);
    let reads = [Ok(holed.clone()), Ok(vec![7])];
    let certificates = ["/AACS/Content000.cer", "/AACS/Content001.cer"];
    assert_eq!(first(&certificates, &reads), (Ok(holed), 1));
    // The same file under the name that some copy programs give it.
    let renamed = ["/AACS/Unit_Key_RO.inf", "/AACS/Unit_Key_RO.bak"];
    assert_eq!(first(&renamed, &reads), (Ok(vec![7]), 2));
}

#[test]
fn a_key_file_that_lost_its_last_keys_gives_way_to_its_copy() {
    // 60 keys from the second sector on, the last of them in the third.
    let mut whole = sectors(&[1, 5, 5]);
    whole[..4].copy_from_slice(&0x800u32.to_be_bytes());
    whole[0x800..0x802].copy_from_slice(&60u16.to_be_bytes());
    let mut lost = whole.clone();
    lost[0x1000..].fill(0);
    let reads = [Ok(lost.clone()), Ok(whole.clone())];
    assert_eq!(first(&PATHS, &reads), (Ok(whole.clone()), 2));
    // Of 40 keys none lies there.
    for file in [&mut whole, &mut lost] {
        file[0x800..0x802].copy_from_slice(&40u16.to_be_bytes());
        assert_eq!(
            first(&PATHS, &[Ok(file.clone()), Ok(vec![7])]),
            (Ok(file.clone()), 1)
        );
        assert!(!key_block_blank(file));
    }
    lost[0x800..0x1000].fill(0);
    assert!(key_block_blank(&lost));
    assert!(!key_block_blank(&[]));
}

// An MKB of records of `lengths`, with zeros behind them up to `size` bytes.
fn mkb(lengths: &[usize], size: usize) -> Vec<u8> {
    let mut mkb = Vec::new();
    for length in lengths {
        let [_, a, b, c] = (*length as u32).to_be_bytes();
        mkb.extend([0x10, a, b, c]);
        mkb.resize(mkb.len() + length - 4, 0xEE);
    }
    let end = mkb.len().max(size);
    mkb.resize(end, 0);
    mkb
}

// What comes of the files, and how much was read of each in turn.
fn read_of(files: &[Vec<u8>]) -> (Vec<u8>, Vec<(usize, usize)>) {
    let mut reads = Vec::new();
    let names: Vec<_> = (0..files.len()).map(|at| at.to_string()).collect();
    let paths: Vec<_> = names.iter().map(|at| format!("{at}/MKB_RO.inf")).collect();
    let got = read_mkb(&paths, |path, want| {
        let at: usize = path[..1].parse().expect("a number");
        let file = &files[at];
        let len = want.min(file.len());
        reads.push((at, len));
        Ok::<_, Unread<&str>>(file[..len].to_vec())
    });
    (got.expect("MKB"), reads)
}

#[test]
fn an_mkb_is_read_as_far_as_its_records_go() {
    const MB: usize = 1 << 20;
    let small = mkb(&[16, 3 * MB], 8 * MB);
    let (got, reads) = read_of(std::slice::from_ref(&small));
    assert!(got == small[..16 + 3 * MB]);
    assert_eq!(reads, [(0, 4 * MB)]);
    // The second record goes past what was read at first.
    let large = mkb(&[16, 9 * MB, 100], 12 * MB);
    let (got, reads) = read_of(std::slice::from_ref(&large));
    assert!(got == large[..116 + 9 * MB]);
    assert_eq!(reads, [(0, 4 * MB), (0, 9 * MB + 20), (0, 12 * MB)]);
    // One that says it is larger than any gets no more than 64 MB, and ends.
    let endless = mkb(&[16], 0).repeat(5 * MB);
    let (got, reads) = read_of(&[endless]);
    assert_eq!((got.len(), reads.last()), (64 * MB, Some(&(0, 64 * MB))));
}

#[test]
fn a_cut_mkb_gives_way_to_its_copy() {
    let whole = mkb(&[16, 5000, 5000], 0);
    let mut holed = whole.clone();
    holed[4096..6144].fill(0);
    for damaged in [whole[..6000].to_vec(), whole[..18].to_vec(), holed] {
        let (got, reads) = read_of(&[damaged.clone(), whole.clone()]);
        assert!(got == whole);
        assert_eq!(reads.len(), 2);
        let (got, _) = read_of(&[damaged.clone(), damaged.clone()]);
        assert!(damaged.starts_with(&got) && got.len() >= 16);
    }
    // One without an end mark is whole.
    assert_eq!(read_of(&[whole.clone(), whole.clone()]).1.len(), 1);
}
