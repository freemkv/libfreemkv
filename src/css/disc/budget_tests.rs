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
    use super::tests::{C, found, sector};
    // The last sector of the gap before the first listed VOB, then that VOB's own.
    let at = PART_START + 10_010 - 1;
    let wire = [sector(&C, false).0, sector(&C, false).0].concat();
    let mut css = hidden_vobs();
    let mut other = DecryptKeys::Css {
        title_key: super::tests::A,
    };
    for _ in 0..2 {
        // The scan meets enough ciphertext to prove it, and no key.
        let r = css.decrypt_scanning(at, &mut wire.clone(), &mut other, &mut |_| {
            found(None).map(|mut s| {
                for _ in 0..4 {
                    s.marks.add(Verdict::Fail);
                }
                s
            })
        });
        assert!(matches!(r, Err(Error::WholeDiscKeyMissing)), "{r:?}");
    }
    css.decrypt(at, &mut wire[..2048].to_vec(), &mut other)
        .unwrap();
    assert_eq!(css.take_unopened(), 1);
}

// Ciphertext a scan proved shows the disc has CSS: a later pack no key opens is counted even
// where its own run shows nothing.
#[test]
fn packs_of_a_hidden_vob_before_proven_ciphertext_are_counted() {
    use super::tests::{B, found, sector};
    let mut css = hidden_vobs();
    let (wire, _) = sector(&B, false);
    let mut other = DecryptKeys::None;
    let mut scans = 0;
    for at in [PART_START + 50_000, PART_START + 50_010] {
        let mut buf = wire.clone();
        css.decrypt_scanning(at, &mut buf, &mut other, &mut |_| {
            scans += 1;
            found(None).map(|mut s| {
                for _ in 0..4 {
                    s.marks.add(Verdict::Fail);
                }
                s
            })
        })
        .unwrap();
        assert!(buf == wire);
        assert_eq!(css.take_unopened(), 1, "{at}");
    }
    assert_eq!(scans, 1);
}

// A key is carried within the gap it opened, never back into an earlier one.
#[test]
fn a_hidden_key_does_not_open_an_earlier_gap() {
    use super::tests::{A, B, C, sector};
    let mut css = hidden_vobs();
    let mut other = DecryptKeys::Css { title_key: A };
    let (mut first, _) = sector(&B, true);
    css.decrypt(PART_START + 50_000, &mut first, &mut other)
        .unwrap();
    let (wire, _) = sector(&C, false);
    let mut buf = wire.clone();
    css.decrypt(PART_START + 10_012, &mut buf, &mut other)
        .unwrap();
    assert!(buf == wire, "a key of another gap may not garble it");
    assert_eq!(css.take_unopened(), 1);
}

#[test]
fn a_scan_rules_out_only_the_sectors_it_read() {
    use super::tests::{C, sector};
    let (wire, _) = sector(&C, false);
    let (hi, lo) = (PART_START + 50_000, PART_START + 10_012);
    let mut css = hidden_vobs();
    let mut scanned = Vec::new();
    for at in [hi, hi - 3, lo] {
        let mut buf = wire.clone();
        css.decrypt_scanning(at, &mut buf, &mut DecryptKeys::None, &mut |gap| {
            scanned.extend(gap.iter().map(|e| (e.start_lba, e.sector_count)));
            super::tests::found(None)
        })
        .unwrap();
    }
    assert_eq!(scanned, [(hi, 50_000), (hi - 3, 3), (lo, 8)]);
}

// A scan's answer: `key`, met at the `tried`th sector.
fn met(key: [u8; 5], tried: u32) -> Result<crate::css::Search> {
    Ok(crate::css::Search {
        key: Some(key),
        looked: true,
        missed: false,
        tried,
        marks: Default::default(),
    })
}

#[test]
fn a_key_a_scan_finds_further_on_is_kept() {
    use super::tests::{A, B, C};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    let mut scans = 0;
    let mut read = |lba: u32, key: [u8; 5], seed: u32| {
        let (wire, plain) = crate::css::checkable_sectors(&key, 8, seed);
        let mut buf = wire.clone();
        css.decrypt_scanning(lba, &mut buf, &mut DecryptKeys::None, &mut |_| {
            scans += 1;
            if scans == 1 { met(B, 150) } else { met(C, 8) }
        })
        .unwrap();
        (buf == wire, buf == plain, css.take_unopened(), scans)
    };
    assert_eq!(read(at, A, 1), (true, false, 8, 1));
    assert_eq!(read(at + 100, B, 2), (false, true, 0, 1));
    assert_eq!(read(at + 200, C, 3), (false, true, 0, 2));
}

#[test]
fn a_key_ahead_is_looked_for_once() {
    use super::tests::{B, C};
    let mut css = hidden_vobs();
    let mut scans = 0;
    for i in 0..20u32 {
        let key = if i % 2 == 0 { C } else { B };
        let (mut buf, plain) = crate::css::checkable_sectors(&key, 8, i + 1);
        let at = PART_START + 50_000 + i * 100;
        css.decrypt_scanning(at, &mut buf, &mut DecryptKeys::None, &mut |_| {
            scans += 1;
            met(B, 5_000)
        })
        .unwrap();
        assert!(
            key != B || buf == plain,
            "the B run at {at} stays scrambled"
        );
    }
    assert_eq!(scans, 1);
}

#[test]
fn a_re_read_takes_the_key_of_its_place() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    for (lba, key) in [(at, A), (at + 100, B)] {
        let (mut buf, _) = sector(&key, true);
        css.decrypt(lba, &mut buf, &mut DecryptKeys::None).unwrap();
    }
    let (mut buf, plain) = sector(&A, false);
    css.decrypt(at + 1, &mut buf, &mut DecryptKeys::None)
        .unwrap();
    assert!(buf == plain);
}

// `n` checkable packs under `key`, as `(wire, plain)`.
fn checkable(key: [u8; 5], n: usize, seed: u32) -> (Vec<u8>, Vec<u8>) {
    crate::css::checkable_sectors(&key, n, seed)
}

#[test]
fn a_run_over_two_hidden_vobs_opens_each_with_its_own_key() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let none = &mut DecryptKeys::None;
    let mut css = hidden_vobs();
    let (mut first, _) = sector(&A, true);
    css.decrypt(at, &mut first, none).unwrap();
    let parts = [
        checkable(A, 4, 1),
        sector(&A, false),
        checkable(A, 2, 2),
        sector(&A, false),
        sector(&B, true),
        checkable(B, 4, 3),
    ];
    let wire: Vec<u8> = parts.iter().flat_map(|p| p.0.clone()).collect();
    let plain: Vec<u8> = parts.iter().flat_map(|p| p.1.clone()).collect();
    let mut buf = wire.clone();
    css.decrypt(at + 1, &mut buf, none).unwrap();
    // Pack 7 is at the border: nothing says which key it is under.
    let border = 7 * 2048..8 * 2048;
    assert!(buf[..border.start] == plain[..border.start]);
    assert!(buf[border.clone()] == wire[border.clone()]);
    assert!(buf[border.end..] == plain[border.end..]);
    assert_eq!(css.take_unopened(), 1);

    let (a, b) = (checkable(A, 4, 1), sector(&B, true));
    let mut buf = [a.0.clone(), b.0].concat();
    let mut css = hidden_vobs();
    css.decrypt(at, &mut buf, none).unwrap();
    assert!(buf[..a.0.len()] == a.0, "no proof of a key for these");
    assert!(buf[a.0.len()..] == b.1);
    assert_eq!(css.take_unopened(), 4);
}

// One pack, cribbed, at one sector of the data area; the rest is the disc.
struct OnePack {
    disc: CountingDisc,
    at: u32,
    pack: Vec<u8>,
}

impl SectorSource for OnePack {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        let n = self.disc.read_sectors(lba, count, buf, recovery)?;
        for (at, sect) in (lba..).zip(buf[..n].chunks_mut(2048)) {
            if at == self.at {
                sect.copy_from_slice(&self.pack);
            }
        }
        Ok(n)
    }
}

// A scan that finds its key late costs the shared budget too.
#[test]
fn sets_keyed_late_share_the_scan_budget() {
    let files = (1..=16)
        .map(|i| {
            file(
                &format!("VTS_{i:02}_1.VOB"),
                100 + i,
                100_000,
                60_000 * 2048,
                false,
            )
        })
        .collect();
    let (fs, disc) = parsed(files);
    let mut source = OnePack {
        disc,
        at: PART_START + 149_000,
        pack: super::tests::sector(&super::tests::A, true).0,
    };
    DiscKeys::new(&fs, &mut source, None).unwrap();
    let read = data_reads(&source.disc);
    assert!(read <= 420_000, "{read} sectors read");
}

// One passing check comes by chance: on its own it proves no key.
#[test]
fn a_key_passing_one_check_opens_nothing() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    let none = &mut DecryptKeys::None;
    let (mut first, _) = sector(&B, true);
    css.decrypt(at, &mut first, none).unwrap();
    let mut one = sector(&B, false).1;
    one[0x200..0x204].copy_from_slice(&[0, 0, 1, 1]);
    crate::css::lfsr::scramble_sector(&B, &mut one);
    let wire = [checkable(A, 4, 1).0, one, checkable(A, 4, 2).0].concat();
    let mut buf = wire.clone();
    css.decrypt(at + 1, &mut buf, none).unwrap();
    assert!(buf == wire);
    assert_eq!(css.take_unopened(), 9);
}

#[test]
fn a_run_with_a_crib_of_each_hidden_vob_opens_both() {
    use super::tests::{A, B, C, sector};
    let at = PART_START + 50_000;
    let none = &mut DecryptKeys::None;
    let parts = [
        sector(&A, true),
        checkable(A, 4, 1),
        sector(&B, true),
        checkable(B, 4, 3),
    ];
    let mut buf: Vec<u8> = parts.iter().flat_map(|p| p.0.clone()).collect();
    let plain: Vec<u8> = parts.iter().flat_map(|p| p.1.clone()).collect();
    let mut css = hidden_vobs();
    css.decrypt(at, &mut buf, none).unwrap();
    assert!(buf == plain);
    assert_eq!(css.take_unopened(), 0);

    // A pack neither key opens comes first: the last pack still takes the key of the crib
    // before it.
    let bad = checkable(C, 2, 9).0[2048..].to_vec();
    let (a, b, last) = (sector(&A, true), sector(&B, true), sector(&B, false));
    let mut buf = [bad.clone(), a.0, b.0, last.0].concat();
    let mut css = hidden_vobs();
    css.decrypt(at, &mut buf, none).unwrap();
    assert!(buf == [bad, a.1, b.1, last.1].concat());
    assert_eq!(css.take_unopened(), 1);
}

#[test]
fn a_key_is_not_carried_past_a_pack_it_fails() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    let (mut first, _) = sector(&A, true);
    css.decrypt(at, &mut first, &mut DecryptKeys::None).unwrap();
    let a = checkable(A, 4, 1);
    // An audio pack: one check, which A fails and which alone does not prove B.
    let audio = checkable(B, 2, 3).0[2048..].to_vec();
    let rest = [audio, sector(&B, false).0].concat();
    let mut buf = [a.0, rest.clone()].concat();
    css.decrypt_scanning(at + 1, &mut buf, &mut DecryptKeys::None, &mut |_| {
        met(B, 5_000)
    })
    .unwrap();
    assert!(buf == [a.1, rest].concat());
    assert_eq!(css.take_unopened(), 2);
}

#[test]
fn a_run_read_backwards_keeps_the_key_behind_it() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    for (lba, key) in [(at + 1, B), (at, A)] {
        let (mut buf, plain) = sector(&key, true);
        css.decrypt(lba, &mut buf, &mut DecryptKeys::None).unwrap();
        assert!(buf == plain);
    }
    for (lba, key) in [(at + 2, B), (at, A)] {
        let (mut buf, plain) = sector(&key, false);
        css.decrypt(lba, &mut buf, &mut DecryptKeys::None).unwrap();
        assert!(buf == plain, "sector {lba}");
    }
}

// 120 VOBs whose File Entries all continue into one chain of 200 descriptor blocks.
#[test]
fn shared_descriptor_chains_count_against_a_limit() {
    let files = (0..120)
        .map(|i| {
            file(
                &format!("VTS_01_alias{i:04}_1.VOB"),
                1000 + i,
                10_000,
                2048,
                false,
            )
        })
        .collect();
    let (fs, mut disc) = parsed_with(files, |disc| {
        let next = (3u32 << 30) | 2048;
        let mut icb = build_file_icb_ads(&[(9000, 2048)], false);
        icb[216..220].copy_from_slice(&next.to_le_bytes());
        for i in 0..120u32 {
            disc.inner.put_bytes(PART_START + 1000 + i, &icb);
        }
        for i in 0..200u32 {
            let mut aed = [0u8; 2048];
            aed[..2].copy_from_slice(&258u16.to_le_bytes());
            aed[20..24].copy_from_slice(&8u32.to_le_bytes());
            let (len, lba) = if i < 199 {
                (next, 9001 + i)
            } else {
                (2048, 10_000)
            };
            aed[24..28].copy_from_slice(&len.to_le_bytes());
            aed[28..32].copy_from_slice(&lba.to_le_bytes());
            disc.inner.put_bytes(PART_START + 9000 + i, &aed);
        }
    });
    assert_budget_error(&fs, &mut disc);
}

#[test]
fn a_scan_for_a_hidden_vob_says_if_it_missed_sectors() {
    let (wire, _) = super::tests::sector(&super::tests::C, false);
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    let mut buf = wire;
    let (r, events) = crate::testlog::capture(|| {
        css.decrypt_scanning(at, &mut buf, &mut DecryptKeys::None, &mut |_| {
            super::tests::found(None).map(|s| Search { missed: true, ..s })
        })
    });
    r.unwrap();
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "freemkv::css")
        .collect();
    assert_eq!(warns.len(), 1, "{events:?}");
    assert_eq!(warns[0].field("missed"), Some("true"), "{events:?}");
}

// A key from a pack's own crib proves CSS as a scanned one does: later packs left are counted.
#[test]
fn a_cribbed_key_proves_css_for_hidden_packs() {
    use super::tests::{B, C, found, sector};
    let mut css = hidden_vobs();
    let (mut first, plain) = sector(&B, true);
    css.decrypt(PART_START + 50_000, &mut first, &mut DecryptKeys::None)
        .unwrap();
    assert!(first == plain);
    let (wire, _) = sector(&C, false);
    let mut buf = wire.clone();
    css.decrypt_scanning(
        PART_START + 10_012,
        &mut buf,
        &mut DecryptKeys::None,
        &mut |_| found(None),
    )
    .unwrap();
    assert!(buf == wire, "no key may garble it");
    assert_eq!(css.take_unopened(), 1);
}
