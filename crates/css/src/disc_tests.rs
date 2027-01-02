use super::*;
use crate::keyless;
use crate::test_util::{
    CRIB_SEARCHES, RECRACK_ATTEMPTS, checkable_sectors, dvd_pack_header, sector, stray_packs,
    title_vob,
};
use std::io;
use udf::DirImage;
use udf::fixture::{AfterFault, FaultyDisc, MemDisc, failed, meant};

pub(super) const A: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
pub(super) const B: [u8; 5] = [0x07, 0x5A, 0xC3, 0x10, 0x88];

// A key scan's answer, for the scan closures.
pub(super) fn found(key: Option<[u8; 5]>) -> Result<Search> {
    Ok(Search {
        key,
        looked: true,
        missed: false,
        tried: 0,
        marks: Default::default(),
    })
}

fn disc_keys(spans: &[&[(u32, u32)]]) -> DiscKeys {
    DiscKeys {
        groups: spans
            .iter()
            .map(|spans| Group {
                spans: spans.to_vec(),
                key: Some(A),
                name: String::new(),
                vts: 0,
                relative: None,
                suspect: false,
                scan_below: u64::MAX,
                sealed_below: u64::MAX,
                ahead: None,
                read_below: u64::MAX,
            })
            .collect(),
        hidden: None,
        unopened: 0,
    }
}

fn recovered_owner(same_read: bool, grouped: bool) {
    let (wire1, plain1) = sector(&B, true);
    let (wire2, plain2) = sector(&B, false);
    let mut css = if grouped {
        disc_keys(&[&[(10, 2)]])
    } else {
        disc_keys(&[])
    };
    let mut fallback = Some(A);
    if same_read {
        let mut buf = [wire1, wire2].concat();
        css.decrypt(10, &mut buf, &mut fallback).unwrap();
        assert_eq!(buf, [plain1, plain2].concat());
    } else {
        let mut buf = wire1;
        css.decrypt(10, &mut buf, &mut fallback).unwrap();
        assert_eq!(buf, plain1);
        let owner = if grouped { css.groups[0].key } else { fallback };
        assert!(
            owner == Some(B),
            "the recovered key must remain with its owner after the first read"
        );
        let mut buf = wire2;
        css.decrypt(11, &mut buf, &mut fallback).unwrap();
        assert_eq!(buf, plain2);
    }
}

#[test]
fn group_recovery_survives_sectors() {
    recovered_owner(true, true);
}

#[test]
fn group_recovery_survives_reads() {
    recovered_owner(false, true);
}

#[test]
fn fallback_recovery_survives_sectors() {
    recovered_owner(true, false);
}

#[test]
fn fallback_recovery_survives_reads() {
    recovered_owner(false, false);
}

fn false_crib() -> Vec<u8> {
    let mut wire = vec![0; 2048];
    wire[0x14] = 0x30;
    dvd_pack_header(&mut wire, 0xBD);
    for (i, b) in wire.iter_mut().enumerate().take(0x80).skip(0x20) {
        *b = (i % 4) as u8;
    }
    for (i, b) in wire.iter_mut().enumerate().skip(0x80) {
        *b = ((i * 37 + 11) % 251) as u8;
    }
    assert!(keyless::attack_crib(&wire).is_some());
    assert!(keyless::crack_title_key(&wire).is_none());
    wire
}

#[test]
fn same_owner_retry_cadence_includes_clear_sectors() {
    for grouped in [true, false] {
        let wire = false_crib();
        let mut css = if grouped {
            disc_keys(&[&[(10, 128)]])
        } else {
            disc_keys(&[])
        };
        let mut buf = Vec::new();
        for _ in 0..64 {
            buf.extend_from_slice(&wire);
            buf.extend_from_slice(&[0; 2048]);
        }
        RECRACK_ATTEMPTS.with(|c| c.set(0));
        css.decrypt(10, &mut buf, &mut Some(A)).unwrap();
        assert_eq!(RECRACK_ATTEMPTS.with(|c| c.get()), 6);
    }
}

#[test]
fn equal_key_bytes_do_not_merge_different_owners() {
    let wire = false_crib();
    let mut css = disc_keys(&[&[(10, 1)], &[(11, 1)]]);
    let mut buf = [wire.clone(), wire].concat();
    RECRACK_ATTEMPTS.with(|c| c.set(0));
    css.decrypt(10, &mut buf, &mut Some(A)).unwrap();
    assert_eq!(RECRACK_ATTEMPTS.with(|c| c.get()), 2);
}

#[test]
fn group_boundaries_return_to_cached_owner_and_preserve_tail() {
    let (b1, p1) = sector(&B, true);
    let (a, p2) = sector(&A, false);
    let (b2, p3) = sector(&B, false);
    // Group 0 wins the overlap at 10; after group 1 at 11, return to 0.
    let mut css = disc_keys(&[&[(10, 1), (12, 1)], &[(10, 2)]]);
    let tail = b2[..511].to_vec();
    let mut buf = [b1, a, b2, tail.clone()].concat();
    css.decrypt(10, &mut buf, &mut Some(A)).unwrap();
    assert_eq!(buf, [p1, p2, p3, tail].concat());
    // Addition past u32::MAX must not wrap back into group 1 at LBA 0.
    let mut css = disc_keys(&[&[(u32::MAX, 2)], &[(0, 1)]]);
    let (b1, p1) = sector(&B, true);
    let (b2, p2) = sector(&B, false);
    let mut buf = [b1, b2].concat();
    css.decrypt(u32::MAX, &mut buf, &mut Some(A)).unwrap();
    assert_eq!(buf, [p1, p2].concat());
}

// Runs must equal first-match ownership sector by sector, for overlapping and adjacent spans.
#[test]
fn owner_runs_match_first_match_ownership() {
    let css = disc_keys(&[
        &[(10, 5), (30, 3)],
        &[(12, 10), (40, 2)],
        &[(22, 4), (26, 4), (33, 1)],
        &[(5, 30), (60, 1)],
    ]);
    for lba in 0..70u32 {
        for len in 1..40usize {
            let mut expect = Vec::new();
            for i in 0..len {
                let o = css.group_at(u64::from(lba) + i as u64);
                match expect.last_mut() {
                    Some((_, e, last)) if *last == o => *e = i + 1,
                    _ => expect.push((i, i + 1, o)),
                }
            }
            assert_eq!(css.runs(lba, len), expect, "lba {lba} len {len}");
        }
    }
}

pub(super) const C: [u8; 5] = [0x13, 0x9D, 0x51, 0x6A, 0x2C];

// A file whose crack saw only clear sectors keys a later scrambled pack from its own crib,
// and blanks and counts one no crib or verified key opens.
#[test]
fn clear_verdict_group_cracks_or_counts_a_later_scrambled_pack() {
    let mut css = disc_keys(&[&[(10, 2)]]);
    css.groups[0].key = None;
    let (w1, p1) = sector(&B, false);
    let (w2, p2) = sector(&B, true);
    let mut buf = [w1, w2].concat();
    css.decrypt(10, &mut buf, &mut None).unwrap();
    assert_eq!(buf, [p1, p2].concat());

    // Another file's key makes this a disc known to be encrypted.
    let mut css = disc_keys(&[&[(10, 1)], &[(20, 1)]]);
    css.groups[0].key = None;
    let (mut buf, _) = sector(&B, false);
    css.decrypt(10, &mut buf, &mut None).unwrap();
    assert!(buf == [0; 2048]);
    assert_eq!(css.take_unopened(), 1);
}

// Read time: a group whose crack saw only clear sectors meets crib-less scrambled packs;
// another group's key that verifies on them opens them.
#[test]
fn clear_verdict_group_takes_a_verified_key_at_read_time() {
    let mut css = disc_keys(&[&[(10, 1)], &[(20, 8)]]);
    css.groups[1].key = None;
    let (mut buf, plain) = checkable_sectors(&A, 8, 4);
    css.decrypt(20, &mut buf, &mut None).unwrap();
    assert!(buf == plain);
}

// A source of `n` scrambled packs, one per LBA, logging each read; `fail` picks the reads
// that error instead.
struct SampleSource {
    image: Vec<u8>,
    reads: Vec<(u32, u32)>,
    fail: fn(u32) -> Option<Fault>,
}

impl SampleSource {
    fn new(n: usize, fail: fn(u32) -> Option<Fault>) -> Self {
        let (wire, _) = sector(&A, false);
        Self {
            image: wire.repeat(n),
            reads: Vec::new(),
            fail,
        }
    }
}

impl SectorRead for SampleSource {
    fn capacity_sectors(&self) -> u32 {
        0
    }

    fn fault(&self, error: &io::Error) -> Fault {
        meant(error)
    }

    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        self.reads.push((lba, (buf.len() / 2048) as u32));
        if let Some(fault) = (self.fail)(lba) {
            return Err(failed(fault));
        }
        let at = lba as usize * 2048;
        buf.copy_from_slice(&self.image[at..at + buf.len()]);
        Ok(buf.len())
    }
}

// Whether `e` is a read's error, one that means `fault`.
fn is_read(e: &Error, fault: Fault) -> bool {
    matches!(e, Error::Udf(udf::Error::Read(e)) if meant(e) == fault)
}

fn never(_: u32) -> Option<Fault> {
    None
}

// A group within SAMPLE_BATCHES batches is sampled whole, every span from its first sector.
#[test]
fn sample_reads_every_sector_of_a_small_group() {
    let mut src = SampleSource::new(400, never);
    let got = sample_scrambled(&mut src, &[(100, 10), (200, 100), (350, 1)], None);
    assert_eq!(got.unwrap().len(), 111 * 2048, "{:?}", src.reads);
    assert_eq!(src.reads, [(100, 10), (200, 64), (264, 36), (350, 1)]);
}

// A larger group: SAMPLE_BATCHES batches from its first sector to its last, none crossing
// out of its span.
#[test]
fn sample_spreads_batches_across_a_large_groups_spans() {
    let mut src = SampleSource::new(2000, never);
    let set = vec![(0, 700), (800, 900)];
    let got = sample_scrambled(&mut src, &set, None).unwrap();
    let reads = src.reads;
    assert_eq!(reads.len() as u32, SAMPLE_BATCHES, "{reads:?}");
    assert_eq!(reads[0], (0, 64));
    assert_eq!(reads.last(), Some(&(1636, 64)));
    assert!(reads.iter().any(|&(lba, _)| lba < 700) && reads.iter().any(|&(lba, _)| lba >= 800));
    for &(lba, n) in &reads {
        let end = lba + n;
        assert!(
            set.iter()
                .any(|&(start, count)| lba >= start && end <= start + count)
        );
    }
    let sectors: u32 = reads.iter().map(|&(_, n)| n).sum();
    assert_eq!(got.len(), sectors as usize * 2048);
}

#[test]
fn sample_keeps_only_scrambled_packs() {
    let mut src = SampleSource::new(4, never);
    src.image[2048..4096].fill(0);
    let got = sample_scrambled(&mut src, &[(0, 4)], None).unwrap();
    assert_eq!(got.len(), 3 * 2048);
}

// A read error fails the sample only when no batch could be read; a CSS-locked read is
// no error; a Stop, polled or returned by a later read, halts.
#[test]
fn sample_read_errors_locked_reads_and_halt() {
    let mut src = SampleSource::new(2000, |_| Some(Fault::NoAnswer));
    let r = sample_scrambled(&mut src, &[(0, 2000)], None);
    assert!(
        r.as_ref().is_err_and(|e| is_read(e, Fault::NoAnswer)),
        "{r:?}"
    );

    let mut src = SampleSource::new(2000, |lba| (lba > 0).then_some(Fault::NoAnswer));
    let got = sample_scrambled(&mut src, &[(0, 2000)], None).unwrap();
    assert_eq!(got.len(), 64 * 2048);

    let mut src = SampleSource::new(2000, |_| Some(Fault::Locked));
    let got = sample_scrambled(&mut src, &[(0, 2000)], None).unwrap();
    assert!(got.is_empty());

    let mut src = SampleSource::new(2000, |lba| (lba > 0).then_some(Fault::Ended));
    let r = sample_scrambled(&mut src, &[(0, 2000)], None);
    assert!(r.as_ref().is_err_and(|e| is_read(e, Fault::Ended)), "{r:?}");

    let stop = AtomicBool::new(true);
    let mut src = SampleSource::new(2000, never);
    let r = sample_scrambled(&mut src, &[(0, 2000)], Some(&stop));
    assert!(matches!(r, Err(Error::Stopped)), "{r:?}");
    assert!(src.reads.is_empty());
}

fn group(vts: u8, key: Option<[u8; 5]>) -> Group {
    Group {
        spans: Vec::new(),
        key,
        name: String::new(),
        vts,
        relative: None,
        suspect: false,
        scan_below: u64::MAX,
        sealed_below: u64::MAX,
        ahead: None,
        read_below: u64::MAX,
    }
}

// Candidates: the relative's key, then nearest VTS first (ties to the lower VTS), each key
// once and none from a group without a key.
#[test]
fn candidates_try_the_relative_then_the_nearest_vts_once_each() {
    const D: [u8; 5] = [0xD0; 5];
    const E: [u8; 5] = [0xE0; 5];
    let groups = vec![
        group(1, Some(A)),
        group(5, Some(D)),
        group(3, Some(B)),
        group(0, Some(E)),
        group(2, Some(A)),
        group(4, None),
    ];
    let mut me = group(4, None);
    assert_eq!(candidates(&groups, &me), [B, D, A, E]);
    me.relative = Some(0);
    assert_eq!(candidates(&groups, &me), [A, B, D, E]);
}

// DiscKeys::new over a folder of `files` (name, wire).
fn disc_keys_of(files: &[(&str, Vec<u8>)]) -> Result<DiscKeys> {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    for (name, wire) in files {
        std::fs::write(video.join(name), wire).unwrap();
    }
    let mut image = DirImage::open(dir.path()).unwrap();
    let fs = udf::read_filesystem(&mut image).unwrap();
    DiscKeys::new(&fs, &mut image, None)
}

// Titles first, then menus (each pointing at its title set), then VIDEO_TS.VOB.
#[test]
fn groups_record_their_name_vts_and_title_set() {
    let clear = vec![0u8; 2048];
    let css = disc_keys_of(&[
        ("VIDEO_TS.VOB", clear.clone()),
        ("VTS_01_0.VOB", clear.clone()),
        ("VTS_01_1.VOB", clear.clone()),
        ("VTS_01_2.VOB", clear.clone()),
        ("VTS_12_0.VOB", clear.clone()),
        ("VTS_12_1.VOB", clear.clone()),
        ("VTS_13_0.VOB", clear),
    ])
    .unwrap();
    let got: Vec<_> = css
        .groups
        .iter()
        .map(|g| (g.name.as_str(), g.vts, g.relative, g.spans.len()))
        .collect();
    assert_eq!(
        got,
        [
            ("VTS_01_1.VOB", 1, None, 2),
            ("VTS_12_1.VOB", 12, None, 1),
            ("VTS_01_0.VOB", 1, Some(0), 1),
            ("VTS_12_0.VOB", 12, Some(1), 1),
            ("VTS_13_0.VOB", 13, None, 1),
            ("VIDEO_TS.VOB", 0, None, 1),
        ]
    );
}

// Read time: another group's key that cannot be checked on the packs in hand is no key.
#[test]
fn clear_verdict_group_never_takes_an_unverified_key_at_read_time() {
    let mut css = disc_keys(&[&[(10, 1)], &[(20, 2)]]);
    css.groups[1].key = None;
    let (w1, _) = sector(&C, false);
    let (w2, _) = sector(&C, false);
    let mut buf = [w1, w2].concat();
    css.decrypt(20, &mut buf, &mut None).unwrap();
    assert!(buf == [0; 2 * 2048]);
    assert_eq!(css.take_unopened(), 2);
    assert!(css.groups[1].key.is_none());
}

// A dead bus while a VOB group is keyed is the bus error, wherever it strikes; the group is
// never keyed `None`, as if its files were clear but the disc dirty.
#[test]
fn a_dead_bus_while_keying_a_group_is_the_bus_error() {
    let set = vec![(0, 2000)];
    let is_bus = |e: Option<Error>| e.is_some_and(|e| is_read(&e, Fault::Ended));

    // In the crack: this group has no title set to borrow a key from.
    let mut src = SampleSource::new(2000, |_| Some(Fault::Ended));
    let mut lone = group(1, None);
    lone.spans = set.clone();
    let mut left = MAX_TRIES;
    let r = key_group(&[], &lone, &mut src, None, &mut left);
    assert!(is_bus(r.err()));
    assert_eq!(src.reads.len(), 1, "{:?}", src.reads);

    // In the sample its title set's key is verified on: the crack is not tried after it.
    let titles = [group(1, Some(A))];
    let mut menu = group(1, None);
    menu.relative = Some(0);
    menu.spans = set.clone();
    let mut src = SampleSource::new(2000, |_| Some(Fault::Ended));
    let r = key_group(&titles, &menu, &mut src, None, &mut left);
    assert!(is_bus(r.err()));
    assert_eq!(src.reads.len(), 1, "{:?}", src.reads);

    // Part of the sample was read first: still no sample.
    let mut src = SampleSource::new(2000, |lba| (lba > 0).then_some(Fault::Ended));
    let r = sample_scrambled(&mut src, &set, None);
    assert!(is_bus(r.err()));
    assert_eq!(src.reads.len(), 2, "{:?}", src.reads);
}

#[test]
fn a_failed_sample_does_not_rule_out_the_title_sets_key() {
    let mut image = MemDisc::new();
    image.put_bytes(0, &checkable_sectors(&A, 8, 5).0);
    let mut src = FaultyDisc::new(image, &[0], Fault::NoAnswer, 0).after(AfterFault::Clears);
    let groups = [group(1, Some(A))];
    let mut menu = group(1, None);
    menu.relative = Some(0);
    menu.spans = vec![(0, 8)];
    let mut left = MAX_TRIES;
    let got = key_group(&groups, &menu, &mut src, None, &mut left);
    assert!(
        matches!(got, Ok(Keyed::Key(k)) if k == A),
        "the title set's key verifies on the menu's packs"
    );
}

#[test]
fn a_late_pack_is_keyed_from_the_packs_before_it() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].key = None;
    let (mut buf, plain) = sector(&B, false);
    let mut calls = Vec::new();
    let mut scan = |rest: &[(u32, u32)]| {
        calls.push(rest.to_vec());
        let holds = rest
            .iter()
            .any(|&(start, count)| (start..start + count).contains(&150_000));
        found(holds.then_some(B))
    };
    css.decrypt_scanning(190_000, &mut buf, None, &mut scan)
        .unwrap();
    assert!(buf == plain);
    assert_eq!(calls, [[(190_000, 10_000)], [(140_000, 50_000)]]);
}

#[test]
fn a_whole_disc_read_leaves_stray_scramble_bits_alone() {
    let mut css = disc_keys(&[&[(10, 4)]]);
    css.groups[0].key = None;
    let mut buf = stray_packs();
    css.decrypt(10, &mut buf, &mut None).unwrap();
    assert!(buf == stray_packs());
    assert!(css.groups[0].key.is_none());
}

// What the crack scan finds over all of `image`.
fn scan_outcome(image: Vec<u8>) -> CrackOutcome {
    let n = (image.len() / 2048) as u32;
    let mut src = SampleSource::new(0, never);
    src.image = image;
    let whole = vec![(0, n)];
    crack_key_scan(&mut src, &whole, CRACK_BATCH_SECTORS, None, MAX_TRIES).outcome
}

#[test]
fn stray_bits_are_no_scramble_evidence() {
    let got = scan_outcome(stray_packs());
    assert!(matches!(got, CrackOutcome::Unencrypted), "{got:?}");
    // Ciphertext beside them still counts.
    let cipher = checkable_sectors(&B, 1, 9).0;
    let got = scan_outcome([stray_packs(), cipher].concat());
    assert!(got.is_scrambled_uncracked(), "{got:?}");
}

#[test]
fn a_stray_pack_does_not_hide_the_loss_beside_it() {
    let mut css = disc_keys(&[&[(10, 2)], &[(20, 1)]]);
    css.groups[0].key = None;
    let (wire, _) = sector(&B, false);
    let stray = stray_packs()[..2048].to_vec();
    let mut buf = [stray.clone(), wire].concat();
    css.decrypt(10, &mut buf, &mut None).unwrap();
    assert!(buf == [stray, vec![0; 2048]].concat());
    assert_eq!(css.take_unopened(), 1);
}

#[test]
fn a_few_unjudged_packs_are_no_scramble_evidence() {
    let (pack, _) = sector(&B, false);
    assert_eq!(raw_verdict([pack.as_slice()]), Verdict::Inconclusive);
    let clear = vec![0u8; 8 * 2048];
    let got = scan_outcome([clear.clone(), pack.clone(), clear].concat());
    assert!(matches!(got, CrackOutcome::Unencrypted), "{got:?}");
    let got = scan_outcome(pack.repeat(4));
    assert!(got.is_scrambled_uncracked(), "{got:?}");
}

// The menu's scrambled packs sit between the sampled batches; only its crack scan meets them.
#[test]
fn a_menus_packs_off_the_sample_still_take_the_title_sets_key() {
    let mut menu = vec![0; 1024 * 2048];
    menu[64 * 2048..72 * 2048].copy_from_slice(&checkable_sectors(&A, 8, 2).0);
    let css =
        disc_keys_of(&[("VTS_01_1.VOB", title_vob(&A, 1).0), ("VTS_01_0.VOB", menu)]).unwrap();
    assert_eq!(css.groups[1].key, Some(A));
}

#[test]
fn a_scanned_key_that_fails_on_the_packs_in_hand_is_not_used() {
    let mut css = disc_keys(&[&[(10, 8)]]);
    css.groups[0].key = None;
    let (mut buf, _) = checkable_sectors(&C, 8, 4);
    css.decrypt_scanning(10, &mut buf, None, &mut |_| found(Some(B)))
        .unwrap();
    assert!(buf == [0; 8 * 2048]);
    assert_eq!(css.take_unopened(), 8);
    assert!(css.groups[0].key.is_none());
}

// One pack nothing can judge, on a disc with no other sign of CSS: as the title path does.
#[test]
fn a_lone_unjudged_pack_on_a_clear_disc_is_passed_as_it_is() {
    let mut css = disc_keys(&[&[(10, 1)]]);
    css.groups[0].key = None;
    let (wire, _) = sector(&B, false);
    let mut buf = wire.clone();
    let mut scans = 0;
    let (r, events) = crate::testlog::capture(|| -> Result<()> {
        let mut scan = |_: &[(u32, u32)]| {
            scans += 1;
            found(None)
        };
        css.decrypt_scanning(10, &mut buf, None, &mut scan)?;
        css.decrypt_scanning(10, &mut buf, None, &mut scan)
    });
    r.unwrap();
    assert!(buf == wire);
    assert_eq!(scans, 2, "the second read scans no more");
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "css")
        .count();
    assert_eq!(warns, 1, "{events:?}");
}

#[test]
fn packs_that_read_as_plain_cost_no_key_search() {
    let mut clear = stray_packs();
    for pack in clear.chunks_mut(2048) {
        // A run longer than the longest period tried, and a byte that ends it.
        pack[0x2F] = 0xFF;
        for (i, b) in pack.iter_mut().enumerate().take(0x80).skip(0x30) {
            *b = (i % 4) as u8;
        }
    }
    for pack in clear.chunks(2048) {
        assert!(keyless::attack_crib(pack).is_some());
        assert_eq!(raw_verdict([pack]), Verdict::Pass);
    }
    let mut css = disc_keys(&[&[(10, 4)]]);
    css.groups[0].key = None;
    let mut buf = clear.clone();
    CRIB_SEARCHES.with(|n| n.set(0));
    css.decrypt(10, &mut buf, &mut None).unwrap();
    assert!(buf == clear);
    assert_eq!(CRIB_SEARCHES.with(|n| n.get()), 0);
}

// Its sample is clear and the disc's scan budget is spent before it: the scrambled packs the
// sample meets still take the key a later title set cracks.
#[test]
fn a_crib_less_set_past_the_budget_takes_another_sets_key() {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let clear = std::fs::File::create(video.join("VTS_01_1.VOB")).unwrap();
    clear.set_len(u64::from(MAX_TRIES) * 2048).unwrap();
    drop(clear);
    let (wire, plain) = checkable_sectors(&A, 8, 2);
    let mut late = vec![0; 2048 * 2048];
    late[1133 * 2048..1141 * 2048].copy_from_slice(&wire);
    std::fs::write(video.join("VTS_02_1.VOB"), late).unwrap();
    std::fs::write(video.join("VTS_03_1.VOB"), title_vob(&A, 1).0).unwrap();
    let mut image = DirImage::open(dir.path()).unwrap();
    let fs = udf::read_filesystem(&mut image).unwrap();
    let lba = fs
        .file_extents(&mut image, "/VIDEO_TS/VTS_02_1.VOB")
        .unwrap()[0]
        .0;
    let mut css = DiscKeys::new(&fs, &mut image, None).unwrap();
    let mut buf = vec![0; plain.len()];
    image.read_sectors(lba + 1133, &mut buf, false).unwrap();
    css.decrypt(lba + 1133, &mut buf, &mut None).unwrap();
    assert!(buf == plain);
}

// The key found further on is for the ciphertext beside the stray bits, which no key opens.
#[test]
fn a_stray_pack_does_not_hide_a_files_ciphertext() {
    let mut css = disc_keys(&[&[(10, 2)]]);
    css.groups[0].key = None;
    let (wire, plain) = sector(&B, false);
    let stray = stray_packs()[..2048].to_vec();
    let mut buf = [stray, wire].concat();
    css.decrypt_scanning(10, &mut buf, None, &mut |_| found(Some(B)))
        .unwrap();
    assert!(buf[2048..] == plain);
}

// Past the disc's scan budget, a set whose first sectors are lost still takes a later set's key.
#[test]
fn a_set_past_the_budget_with_a_damaged_start_takes_a_later_sets_key() {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let clear = std::fs::File::create(video.join("VTS_01_1.VOB")).unwrap();
    clear.set_len(u64::from(MAX_TRIES) * 2048).unwrap();
    drop(clear);
    let mut late = vec![0; 2048 * 2048];
    late[1133 * 2048..1141 * 2048].copy_from_slice(&checkable_sectors(&A, 8, 2).0);
    std::fs::write(video.join("VTS_02_1.VOB"), late).unwrap();
    std::fs::write(video.join("VTS_03_1.VOB"), title_vob(&A, 1).0).unwrap();
    let mut image = DirImage::open(dir.path()).unwrap();
    let fs = udf::read_filesystem(&mut image).unwrap();
    let lba = fs
        .file_extents(&mut image, "/VIDEO_TS/VTS_02_1.VOB")
        .unwrap()[0]
        .0;
    let bad: Vec<u32> = (lba..lba + 1024).collect();
    let mut src = FaultyDisc::new(image, &bad, Fault::NoAnswer, 0);
    let css = DiscKeys::new(&fs, &mut src, None).unwrap();
    assert_eq!(css.groups[1].key, Some(A));
}

// A failed call is one bad range in an image; on a drive it ends the scan.
#[test]
fn a_bad_range_in_an_image_does_not_end_the_key_scan() {
    let run = |fail: fn(u32) -> Option<Fault>| {
        let mut src = SampleSource::new(200, fail);
        src.image[100 * 2048..101 * 2048].copy_from_slice(&sector(&A, true).0);
        let mut lone = group(1, None);
        lone.spans = vec![(0, 200)];
        let mut left = MAX_TRIES;
        let got = key_group(&[], &lone, &mut src, None, &mut left);
        (got, src.reads.len())
    };
    let (got, _) = run(|lba| (lba == 0).then_some(Fault::Source));
    assert!(
        matches!(got, Ok(Keyed::Key(k)) if k == A),
        "{:?}",
        got.err()
    );
    let (got, reads) = run(|lba| (lba == 0).then_some(Fault::Ended));
    assert!(got.is_err_and(|e| is_read(&e, Fault::Ended)));
    assert_eq!(reads, 1);
}

#[test]
fn an_unreadable_image_range_gives_no_rest_key() {
    let mut src = SampleSource::new(200, |_| Some(Fault::Source));
    let got = crate::crack_rest(&mut src, &[(0, 200)], 64, None);
    assert!(
        matches!(
            got,
            Ok(Search {
                key: None,
                looked: false,
                ..
            })
        ),
        "{:?}",
        got.err()
    );
}

// Logs each read as `(lba, count)`.
struct ReadLog {
    image: DirImage,
    reads: Vec<(u32, u32)>,
}

impl SectorRead for ReadLog {
    fn capacity_sectors(&self) -> u32 {
        self.image.capacity_sectors()
    }

    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> io::Result<usize> {
        self.reads.push((lba, (buf.len() / 2048) as u32));
        self.image.read_sectors(lba, buf, retry)
    }
}

// A set no key is cracked from is sampled once, for its own look and the later one.
#[test]
fn a_locked_sets_sample_is_read_once() {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let locked = checkable_sectors(&A, 8, 5).0;
    std::fs::write(video.join("VTS_01_1.VOB"), locked).unwrap();
    std::fs::write(video.join("VTS_02_1.VOB"), title_vob(&A, 1).0).unwrap();
    let mut src = ReadLog {
        image: DirImage::open(dir.path()).unwrap(),
        reads: Vec::new(),
    };
    let fs = udf::read_filesystem(&mut src).unwrap();
    let lba = fs
        .file_extents(&mut src.image, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap()[0]
        .0;
    src.reads.clear();
    let css = DiscKeys::new(&fs, &mut src, None).unwrap();
    assert_eq!(css.groups[0].key, Some(A));
    let covering = src
        .reads
        .iter()
        .filter(|&&(at, n)| at <= lba && lba < at + n)
        .count();
    assert_eq!(
        covering, 2,
        "the crack scan and one sample: {:?}",
        src.reads
    );
}

#[test]
fn a_group_is_scanned_again_right_past_the_last_scan() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].key = None;
    let (wire, _) = sector(&B, false);
    let calls = std::cell::Cell::new(0);
    let mut scan = |_: &[(u32, u32)]| {
        calls.set(calls.get() + 1);
        found(None)
    };
    let mut buf = wire.clone();
    css.decrypt_scanning(60_000, &mut buf, None, &mut scan)
        .unwrap();
    let first = calls.get();
    css.decrypt_scanning(110_000, &mut buf, None, &mut scan)
        .unwrap();
    assert!(calls.get() > first, "the sector was not tried yet");
}

#[test]
fn a_damaged_pack_does_not_cost_its_file_the_scanned_key() {
    let mut css = disc_keys(&[&[(10, 8)]]);
    css.groups[0].key = None;
    let (mut buf, plain) = checkable_sectors(&B, 8, 1);
    buf[..2048].copy_from_slice(&checkable_sectors(&C, 1, 2).0);
    css.decrypt_scanning(10, &mut buf, None, &mut |_| found(Some(B)))
        .unwrap();
    assert_eq!(css.groups[0].key, Some(B));
    assert!(buf[2048..] == plain[2048..]);
}

// The scan's key does not open the damaged pack in hand, but opens the next one.
#[test]
fn a_key_met_past_a_damaged_pack_is_kept() {
    let mut css = disc_keys(&[&[(10, 2)]]);
    css.groups[0].key = None;
    let mut buf = checkable_sectors(&C, 1, 1).0;
    let mut scans = 0;
    let mut scan = |_: &[(u32, u32)]| {
        scans += 1;
        found(Some(B))
    };
    css.decrypt_scanning(10, &mut buf, None, &mut scan).unwrap();
    assert!(buf == [0; 2048]);
    assert_eq!(css.take_unopened(), 1);
    let (mut next, plain) = sector(&B, false);
    css.decrypt_scanning(11, &mut next, None, &mut scan)
        .unwrap();
    assert!(next == plain);
    assert_eq!(scans, 2);
}

// Sectors a scan could not read are read again by the scan back from a later pack.
#[test]
fn a_cut_short_scan_is_repeated_right_past_it() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].key = None;
    let wire = checkable_sectors(&C, 1, 1).0;
    let mut calls = Vec::new();
    let mut scan = |rest: &[(u32, u32)]| {
        calls.push(rest.to_vec());
        found(None).map(|s| Search {
            looked: false,
            missed: true,
            ..s
        })
    };
    for at in [60_000, 110_000] {
        css.decrypt_scanning(at, &mut wire.clone(), None, &mut scan)
            .unwrap();
    }
    assert_eq!(
        calls,
        vec![
            vec![(60_000, 140_000)],
            vec![(10_000, 50_000)],
            vec![(110_000, 90_000)],
            vec![(60_000, 50_000)],
        ]
    );
}

// A later scan reads back only over sectors the last one did not read.
#[test]
fn a_scan_does_not_read_back_over_the_last_one() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].key = None;
    let (wire, _) = sector(&B, false);
    let mut calls = Vec::new();
    let mut scan = |rest: &[(u32, u32)]| {
        calls.push(rest.to_vec());
        found(None)
    };
    for at in [60_000, 110_000] {
        css.decrypt_scanning(at, &mut wire.clone(), None, &mut scan)
            .unwrap();
    }
    assert_eq!(
        calls,
        vec![
            vec![(60_000, 140_000)],
            vec![(10_000, 50_000)],
            vec![(110_000, 90_000)],
            vec![]
        ]
    );
}

#[test]
fn a_bad_pack_in_a_menu_does_not_cost_it_the_title_sets_key() {
    let other = checkable_sectors(&C, 1, 3).0;
    let stray = stray_packs()[2048..4096].to_vec();
    for bad in [other, stray] {
        let mut menu = checkable_sectors(&A, 20, 2).0;
        menu[5 * 2048..6 * 2048].copy_from_slice(&bad);
        let css =
            disc_keys_of(&[("VTS_01_1.VOB", title_vob(&A, 1).0), ("VTS_01_0.VOB", menu)]).unwrap();
        assert_eq!(css.groups[1].key, Some(A));
    }
}

#[test]
fn packs_a_files_key_does_not_open_are_blanked_and_count() {
    let mut css = disc_keys(&[&[(10, 3)]]);
    let (first, first_plain) = checkable_sectors(&A, 1, 1);
    let foreign = checkable_sectors(&C, 1, 2).0;
    let (last, last_plain) = checkable_sectors(&A, 1, 3);
    let mut buf = [first, foreign, last].concat();
    css.decrypt(10, &mut buf, &mut None).unwrap();
    assert!(buf == [first_plain, vec![0; 2048], last_plain].concat());
    assert_eq!(css.take_unopened(), 1);
}

// A whole-disc copy never hands on a pack it counts as lost still scrambled, wherever no key
// opens it; the packs beside it stay as they are.
#[test]
fn packs_counted_as_lost_are_blanked() {
    let hole = vec![0u8; 2048];
    let foreign = checkable_sectors(&C, 1, 2).0;
    let none = &mut None;

    // The file's own key does not open it.
    let mut css = disc_keys(&[&[(10, 2)]]);
    let (wire, plain) = checkable_sectors(&A, 1, 1);
    let mut buf = [wire, foreign.clone()].concat();
    css.decrypt(10, &mut buf, none).unwrap();
    assert!(buf == [plain, hole.clone()].concat());
    assert_eq!(css.take_unopened(), 1);

    // No key is found for the file; the pack with stray bits is not lost.
    let mut css = disc_keys(&[&[(10, 2)], &[(20, 1)]]);
    css.groups[0].key = None;
    let stray = stray_packs()[..2048].to_vec();
    let mut buf = [stray.clone(), foreign.clone()].concat();
    let (r, events) = crate::testlog::capture(|| css.decrypt(10, &mut buf, none));
    r.unwrap();
    assert!(buf == [stray, hole.clone()].concat());
    assert_eq!(css.take_unopened(), 1);
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "css"
            && e.field("file").is_some()
            && e.field("lba") == Some("10")
            && e.field("packs") == Some("1")),
        "{events:?}"
    );

    // A hidden VOB: a key opens the pack before it, then none opens any.
    let mut css = disc_keys(&[&[(10_000, 10)]]);
    css.hidden = Some(Hidden {
        opened: Default::default(),
        scans: Default::default(),
        end: 0,
        proven: false,
    });
    let (wire, plain) = sector(&A, true);
    let mut buf = [wire, foreign.clone()].concat();
    css.decrypt(100, &mut buf, none).unwrap();
    assert!(buf == [plain, hole.clone()].concat());
    assert_eq!(css.take_unopened(), 1);
    let mut buf = foreign;
    css.decrypt(20_000, &mut buf, none).unwrap();
    assert!(buf == hole);
    assert_eq!(css.take_unopened(), 1);
}

// A scan that gave no key may still have proven that the file's packs are ciphertext.
#[test]
fn packs_before_proven_ciphertext_are_counted() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].key = None;
    let (wire, _) = sector(&B, false);
    let calls = std::cell::Cell::new(0);
    let mut scan = |_: &[(u32, u32)]| {
        calls.set(calls.get() + 1);
        let mut marks = Marks::default();
        for _ in 0..4 {
            marks.add(Verdict::Fail);
        }
        found(None).map(|s| Search {
            looked: false,
            missed: true,
            marks,
            ..s
        })
    };
    for at in [60_000, 60_100] {
        let mut buf = wire.clone();
        css.decrypt_scanning(at, &mut buf, None, &mut scan).unwrap();
        assert!(buf == [0; 2048]);
        assert_eq!(css.take_unopened(), 1, "at {at}");
        assert_eq!(calls.get(), 2, "at {at}");
    }
}

// Every sample of a set fails, but its crack scan kept packs: they judge another set's key,
// found before it or after it.
#[test]
fn a_set_with_an_unreadable_sample_takes_another_sets_key() {
    for locked_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let video = dir.path().join("VIDEO_TS");
        std::fs::create_dir(&video).unwrap();
        let mut locked = vec![0; 1024 * 2048];
        locked[64 * 2048..72 * 2048].copy_from_slice(&checkable_sectors(&A, 8, 2).0);
        let (keyed_name, locked_name) = match locked_first {
            false => ("VTS_01_1.VOB", "VTS_02_1.VOB"),
            true => ("VTS_02_1.VOB", "VTS_01_1.VOB"),
        };
        std::fs::write(video.join(keyed_name), title_vob(&A, 1).0).unwrap();
        std::fs::write(video.join(locked_name), locked).unwrap();
        let mut image = DirImage::open(dir.path()).unwrap();
        let fs = udf::read_filesystem(&mut image).unwrap();
        let path = format!("/VIDEO_TS/{locked_name}");
        let lba = fs.file_extents(&mut image, &path).unwrap()[0].0;
        let bad = [0, 137, 274, 411, 548, 685, 822, 960].map(|n| lba + n);
        let mut src = FaultyDisc::new(image, &bad, Fault::NoAnswer, 0);
        let css = DiscKeys::new(&fs, &mut src, None).expect("the kept packs prove the key");
        let locked_group = usize::from(!locked_first);
        assert_eq!(css.groups[locked_group].key, Some(A));
    }
}

// Most of a VOB's sectors lost: the scan proves no key missing, so the disc is not refused.
#[test]
fn a_scan_that_lost_most_of_a_vob_refuses_no_disc() {
    let keys_with = |bad_at: &[u32]| {
        let dir = tempfile::tempdir().unwrap();
        let video = dir.path().join("VIDEO_TS");
        std::fs::create_dir(&video).unwrap();
        std::fs::write(video.join("VTS_01_1.VOB"), title_vob(&A, 1).0).unwrap();
        std::fs::write(video.join("VTS_05_1.VOB"), sector(&C, false).0.repeat(600)).unwrap();
        let mut image = DirImage::open(dir.path()).unwrap();
        let fs = udf::read_filesystem(&mut image).unwrap();
        let path = "/VIDEO_TS/VTS_05_1.VOB";
        let lba = fs.file_extents(&mut image, path).unwrap()[0].0;
        let bad: Vec<u32> = bad_at.iter().map(|n| lba + n).collect();
        let mut src = FaultyDisc::new(image, &bad, Fault::NoAnswer, 0);
        DiscKeys::new(&fs, &mut src, None).map(|_| ())
    };
    // One sector in each of the first six scan batches: most of the VOB is not read.
    assert!(keys_with(&[0, 64, 128, 192, 256, 320]).is_ok());
    // Read whole, its key is missing.
    assert!(matches!(keys_with(&[]), Err(Error::NoKey)));
}

// A pack opened by its own key shows that the disc has CSS: later packs no key opens are lost.
#[test]
fn packs_opened_one_by_one_prove_css() {
    let mut css = disc_keys(&[&[(10_000, 10)]]);
    css.groups[0].key = None;
    css.hidden = Some(Hidden {
        opened: Default::default(),
        scans: Default::default(),
        end: 0,
        proven: false,
    });
    let mut scan = |_: &[(u32, u32)]| found(None);
    let mut run = [sector(&A, true).0, checkable_sectors(&C, 1, 2).0].concat();
    css.decrypt_hidden(100, &mut run, None, &mut scan).unwrap();
    assert_eq!(css.take_unopened(), 1);
    let mut run = [sector(&B, false).0, sector(&B, false).0].concat();
    css.decrypt_hidden(20_000, &mut run, None, &mut scan)
        .unwrap();
    assert_eq!(css.take_unopened(), 2);
    assert!(run == [0; 2 * 2048]);
}

/// VTS grouping + title-VOB classification used for per-VTS CSS keys.
#[test]
fn vts_grouping_and_title_vob_classification() {
    assert_eq!(vts_group_of("VTS_01_1.VOB").as_deref(), Some("VTS_01"));
    assert_eq!(vts_group_of("VTS_12_0.VOB").as_deref(), Some("VTS_12"));
    assert_eq!(vts_group_of("VIDEO_TS.IFO"), None);
    assert!(is_title_vob("VTS_01_1.VOB"));
    assert!(is_title_vob("VTS_01_9.VOB"));
    assert!(
        !is_title_vob("VTS_01_0.VOB"),
        "menu VOB is clear, not title"
    );
    assert!(!is_title_vob("VTS_01_1.IFO"));
}

/// The VTS group number must be EXACTLY 2 ASCII digits -- neither a
/// non-numeric group nor a wrong-length one is a valid `VTS_xx` group.
#[test]
fn vts_group_of_requires_exactly_two_digits() {
    assert_eq!(
        vts_group_of("VTS_AB_1.VOB"),
        None,
        "letters are not a group number"
    );
    assert_eq!(
        vts_group_of("VTS_123_1.VOB"),
        None,
        "a 3-digit group is not a valid 2-digit VTS number"
    );
    assert_eq!(
        vts_group_of("VTS_1_1.VOB"),
        None,
        "a 1-digit group is not valid"
    );
    assert_eq!(vts_group_of("VTS_01_1.VOB").as_deref(), Some("VTS_01"));
}
