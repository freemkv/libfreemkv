use super::*;
use crate::udf::fixture::{
    DirSpec, MemDisc, PART_START, build_file_icb_ads, build_udf_skeleton, file, lay_dir,
};

struct CountingDisc {
    inner: MemDisc,
    reads: Vec<u32>,
}

impl SectorSource for CountingDisc {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        self.reads.extend(lba..lba + u32::from(count));
        self.inner.read_sectors(lba, count, buf, recovery)
    }
}

fn parsed(files: Vec<crate::udf::fixture::FileSpec>) -> (UdfFs, CountingDisc) {
    parsed_with(files, |_| {})
}

fn parsed_with(
    files: Vec<crate::udf::fixture::FileSpec>,
    prepare: impl FnOnce(&mut CountingDisc),
) -> (UdfFs, CountingDisc) {
    let mut inner = MemDisc::new();
    build_udf_skeleton(&mut inner, 10);
    lay_dir(
        &mut inner,
        &DirSpec {
            name: String::new(),
            icb_lba: 10,
            dir_data_lba: 20,
            files,
            subdirs: vec![],
        },
    );
    let mut disc = CountingDisc {
        inner,
        reads: vec![],
    };
    prepare(&mut disc);
    let fs = crate::udf::read_filesystem(&mut disc).expect("parse UDF tree");
    disc.reads.clear();
    (fs, disc)
}

// A valid terminating two-block short-AD chain, not a chain-limit error.
fn long_chain(disc: &mut CountingDisc, icb: u32) {
    let ads: Vec<_> = (0..200).map(|i| (10_000 + i * 2, 2048)).collect();
    let mut first = build_file_icb_ads(&ads, false);
    first[56..64].copy_from_slice(&(300u64 * 2048).to_le_bytes());
    first[212..216].copy_from_slice(&(201u32 * 8).to_le_bytes());
    first[1816..1820].copy_from_slice(&((3u32 << 30) | 2048).to_le_bytes());
    first[1820..1824].copy_from_slice(&9000u32.to_le_bytes());
    disc.inner.put_bytes(PART_START + icb, &first);
    let mut aed = [0u8; 2048];
    aed[..2].copy_from_slice(&258u16.to_le_bytes());
    aed[20..24].copy_from_slice(&(100u32 * 8).to_le_bytes());
    for i in 0..100usize {
        let off = 24 + i * 8;
        aed[off..off + 4].copy_from_slice(&2048u32.to_le_bytes());
        aed[off + 4..off + 8].copy_from_slice(&(10_400 + i as u32 * 2).to_le_bytes());
    }
    disc.inner.put_bytes(PART_START + 9000, &aed);
}

#[test]
fn many_aliases_expand_a_terminating_icb_once() {
    let files = (0..512)
        .map(|i| {
            file(
                &format!("VTS_01_alias{i:04}_1.VOB"),
                100,
                10_000,
                2048,
                false,
            )
        })
        .collect();
    let (fs, mut disc) = parsed_with(files, |disc| long_chain(disc, 100));
    assert_eq!(fs.root.entries.len(), 512);
    assert!(fs.root.entries.iter().all(|entry| entry.size == 300 * 2048));
    let keys = DiscKeys::new(&fs, &mut disc, None).unwrap();
    assert_eq!(keys.groups.len(), 1);
    let icb_reads = disc
        .reads
        .iter()
        .filter(|&&at| at == PART_START + 100)
        .count();
    let aed_reads = disc
        .reads
        .iter()
        .filter(|&&at| at == PART_START + 9000)
        .count();
    assert_eq!(
        (keys.groups[0].spans.len(), icb_reads, aed_reads),
        (300, 1, 1)
    );
}

fn fragmented_files(
    groups: u32,
    files_per_group: u32,
    title: bool,
) -> Vec<crate::udf::fixture::FileSpec> {
    let ads: Vec<_> = (0..200).map(|i| (10_000 + i * 2, 2048)).collect();
    (1..=groups)
        .flat_map(|group| {
            let ads = &ads;
            (0..files_per_group).map(move |i| {
                let name = format!("VTS_{group:02}_alias{i:04}_{}.VOB", u8::from(title));
                crate::udf::fixture::file_ads(&name, 1000 + group * 500 + i, ads, false)
            })
        })
        .collect()
}

fn assert_budget_error(fs: &UdfFs, disc: &mut CountingDisc) {
    let result = DiscKeys::new(fs, disc, None);
    assert!(
        matches!(result, Err(Error::DiscRead { sector, status: None, sense: None }) if sector == u64::from(PART_START)),
        "aggregate extent budget must fail with a metadata DiscRead error"
    );
}

#[test]
fn distinct_icbs_share_a_budget_across_groups() {
    // Each group is below 65,536 tuples; their retained membership exceeds it.
    let (fs, mut disc) = parsed(fragmented_files(2, 170, false));
    assert_budget_error(&fs, &mut disc);
}

#[test]
fn spans_within_the_walk_limit_are_accepted() {
    // 44,000 spans in two groups.
    let (fs, mut disc) = parsed(fragmented_files(2, 110, true));
    let keys = DiscKeys::new(&fs, &mut disc, None).unwrap();
    assert_eq!(keys.groups.len(), 2);
    assert!(keys.groups.iter().all(|group| group.spans.len() == 22_000));
}

#[test]
fn aliases_preserve_title_eligibility_and_title_traversal_order() {
    for files in [
        vec![
            file("VTS_01_0.VOB", 100, 9000, 2048, false),
            file("VTS_01_1.VOB", 101, 10_000, 2048, false),
            file("VTS_01_9.VOB", 100, 9000, 2048, false),
        ],
        vec![
            file("VTS_01_1.VOB", 101, 10_000, 2048, false),
            file("VTS_01_2.VOB", 100, 9000, 2048, false),
            file("VTS_01_z_0.VOB", 100, 9000, 2048, false),
        ],
    ] {
        let (fs, mut disc) = parsed(files);
        let keys = DiscKeys::new(&fs, &mut disc, None).unwrap();
        let data_reads: Vec<_> = disc
            .reads
            .iter()
            .copied()
            .filter(|&at| at >= PART_START + 9000)
            .collect();
        assert_eq!(data_reads, [PART_START + 10_000, PART_START + 9000]);
        assert_eq!(keys.groups[0].spans.len(), 2);
        assert!(matches!(keys.groups[0].keys, DecryptKeys::None));
    }
}

#[test]
fn small_fragmented_clear_dvd_keeps_all_spans() {
    let (fs, mut disc) = parsed(fragmented_files(2, 3, true));
    let keys = DiscKeys::new(&fs, &mut disc, None).unwrap();
    assert_eq!(keys.groups.len(), 2);
    assert!(keys.groups.iter().all(|group| group.spans.len() == 600));
    assert!(
        keys.groups
            .iter()
            .all(|group| matches!(group.keys, DecryptKeys::None))
    );
}

#[test]
fn two_large_groups_keep_all_their_spans() {
    // 40,000 spans over two groups fit.
    let (fs, mut disc) = parsed(fragmented_files(2, 100, true));
    let keys = DiscKeys::new(&fs, &mut disc, None).unwrap();
    assert_eq!(keys.groups.len(), 2);
    assert!(keys.groups.iter().all(|group| group.spans.len() == 20_000));
}

#[test]
fn holes_count_against_the_walk_limit() {
    let (fs, mut disc) = parsed_with(fragmented_files(2, 170, false), |disc| {
        let ads: Vec<_> = (0..200).map(|i| (10_000 + i * 2, 2048)).collect();
        let mut icb = build_file_icb_ads(&ads, false);
        for k in 0..ads.len() {
            icb[219 + k * 8] |= 0x40; // extent type 1: allocated, not recorded
        }
        for group in 1..=2u32 {
            for i in 0..170u32 {
                disc.inner
                    .put_bytes(PART_START + 1000 + group * 500 + i, &icb);
            }
        }
    });
    assert_budget_error(&fs, &mut disc);
}

#[test]
fn a_vob_with_a_damaged_file_entry_does_not_refuse_the_others() {
    let files = vec![
        file("VTS_01_1.VOB", 100, 10_000, 2048, false),
        file("VTS_03_0.VOB", 101, 12_000, 2048, false),
    ];
    let (fs, mut disc) = parsed_with(files, |disc| {
        disc.inner.put_bytes(PART_START + 101, &[0; 2048]);
    });
    let keys = DiscKeys::new(&fs, &mut disc, None).unwrap();
    assert_eq!(keys.groups.len(), 1);
}

// Three title sets of 60,000 sectors each.
fn three_large_sets() -> (UdfFs, CountingDisc) {
    let files = (0..3)
        .map(|i| {
            file(
                &format!("VTS_{:02}_1.VOB", i + 1),
                100 + i,
                100_000 * (i + 1),
                60_000 * 2048,
                false,
            )
        })
        .collect();
    parsed(files)
}

fn data_reads(disc: &CountingDisc) -> usize {
    disc.reads
        .iter()
        .filter(|&&at| at >= PART_START + 100_000)
        .count()
}

#[test]
fn clear_title_sets_share_one_scan_budget() {
    let (fs, mut disc) = three_large_sets();
    DiscKeys::new(&fs, &mut disc, None).unwrap();
    let read = data_reads(&disc);
    assert!(read <= 54_000, "{read} sectors read");
}

// Every data sector is one crib-less scrambled pack.
struct AllScrambled {
    disc: CountingDisc,
    pack: Vec<u8>,
}

impl SectorSource for AllScrambled {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        let n = self.disc.read_sectors(lba, count, buf, recovery)?;
        for (at, sect) in (lba..).zip(buf[..n].chunks_mut(2048)) {
            if at >= PART_START + 100_000 {
                sect.copy_from_slice(&self.pack);
            }
        }
        Ok(n)
    }
}

#[test]
fn uncracked_groups_share_one_scan_budget() {
    let (fs, disc) = three_large_sets();
    let pack = crate::css::checkable_sectors(&super::tests::B, 1, 1).0;
    let mut source = AllScrambled { disc, pack };
    let r = DiscKeys::new(&fs, &mut source, None);
    assert!(matches!(r.err(), Some(Error::WholeDiscKeyMissing)));
    let read = data_reads(&source.disc);
    assert!(read <= 53_000 + 3 * 2 * 512, "{read} sectors read");
}

// A file list spanning two sectors, the second lost: the VOBs it names get no group.
fn hidden_vobs() -> DiscKeys {
    let files = (1..=45)
        .map(|n| {
            file(
                &format!("VTS_{n:02}_1.VOB"),
                100 + n,
                10_000 + n * 10,
                2048,
                false,
            )
        })
        .collect();
    let (fs, mut disc) = parsed_with(files, |disc| {
        disc.inner.put_bytes(PART_START + 21, &[0; 2048]);
    });
    assert!(fs.listing_incomplete());
    DiscKeys::new(&fs, &mut disc, None).unwrap()
}

#[test]
fn packs_of_a_vob_the_list_hides_are_keyed_or_left() {
    use super::tests::{B, C, sector};
    let at = PART_START + 50_000;

    let (mut buf, plain) = sector(&B, true);
    hidden_vobs()
        .decrypt(at, &mut buf, &mut DecryptKeys::None)
        .unwrap();
    assert!(buf == plain, "a pack that cracks is descrambled");

    let mut css = hidden_vobs();
    let (wire, _) = sector(&C, false);
    let mut buf = wire.clone();
    let mut other = DecryptKeys::Css {
        title_key: super::tests::A,
    };
    let (r, events) = crate::testlog::capture(|| css.decrypt(at, &mut buf, &mut other));
    r.unwrap();
    assert!(buf == wire, "no key may garble it");
    assert_eq!(css.take_unopened(), 1);
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "freemkv::css")
        .count();
    assert_eq!(warns, 1, "{events:?}");
}

#[test]
fn a_scan_for_a_hidden_vob_ends_with_the_disc() {
    let (wire, _) = super::tests::sector(&super::tests::C, false);
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    css.end_at(at + 10);
    let mut scanned = Vec::new();
    let mut buf = wire;
    css.decrypt_scanning(at, &mut buf, &mut DecryptKeys::None, &mut |gap| {
        scanned.extend(gap.iter().map(|e| (e.start_lba, e.sector_count)));
        super::tests::found(None)
    })
    .unwrap();
    assert_eq!(scanned, [(at, 10)]);
}

// A key found for one hidden VOB says nothing of the sectors behind it.
#[test]
fn a_second_hidden_vob_gets_a_scan_of_its_own() {
    use super::tests::{A, B};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    for (lba, key) in [(at, A), (at + 100, B)] {
        let (mut buf, plain) = crate::css::checkable_sectors(&key, 8, 1);
        css.decrypt_scanning(lba, &mut buf, &mut DecryptKeys::None, &mut |_| {
            super::tests::found(Some(key))
        })
        .unwrap();
        assert!(buf == plain, "the VOB at {lba} stays scrambled");
    }
    assert_eq!(css.take_unopened(), 0);
}

// Packs of a read that fails are not counted: the read is repeated.
#[test]
fn packs_of_a_failed_read_are_counted_once() {
    use super::tests::{C, sector};
    // The last sector of the gap before the first listed VOB, then that VOB's own.
    let at = PART_START + 10_010 - 1;
    let wire = [sector(&C, false).0, sector(&C, false).0].concat();
    let mut css = hidden_vobs();
    let mut other = DecryptKeys::Css {
        title_key: super::tests::A,
    };
    for _ in 0..2 {
        let r = css.decrypt(at, &mut wire.clone(), &mut other);
        assert!(matches!(r, Err(Error::WholeDiscKeyMissing)), "{r:?}");
    }
    css.decrypt(at, &mut wire[..2048].to_vec(), &mut other)
        .unwrap();
    assert_eq!(css.take_unopened(), 1);
}
