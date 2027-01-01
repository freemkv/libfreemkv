use super::*;
use crate::css::{RECRACK_ATTEMPTS, dvd_pack_header, keyless, lfsr};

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

fn keys(key: [u8; 5]) -> DecryptKeys {
    DecryptKeys::Css { title_key: key }
}

// Keep the oracle before encryption. The second header has no periodic tail,
// so only the persistent recovered key can open it.
pub(super) fn sector(key: &[u8; 5], crib: bool) -> (Vec<u8>, Vec<u8>) {
    let mut plain = vec![0; 2048];
    dvd_pack_header(&mut plain, 0xE0);
    plain[0x54..0x59].copy_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55]);
    for (i, byte) in plain.iter_mut().enumerate().skip(0x59) {
        *byte = if crib { (i % 4) as u8 } else { (i % 251) as u8 };
    }
    let mut wire = plain.clone();
    lfsr::scramble_sector(key, &mut wire);
    assert!(crate::css::scrambled_at(&wire).is_some());
    assert_eq!(keyless::attack_crib(&wire).is_some(), crib);
    if crib {
        assert_eq!(keyless::crack_title_key(&wire), Some(*key));
    }
    (wire, plain)
}

fn disc_keys(spans: &[&[(u32, u32)]]) -> DiscKeys {
    DiscKeys {
        groups: spans
            .iter()
            .map(|spans| Group {
                spans: spans
                    .iter()
                    .map(|&(start_lba, sector_count)| Extent {
                        start_lba,
                        sector_count,
                    })
                    .collect(),
                keys: keys(A),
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
    let mut fallback = keys(A);
    if same_read {
        let mut buf = [wire1, wire2].concat();
        css.decrypt(10, &mut buf, &mut fallback).unwrap();
        assert_eq!(buf, [plain1, plain2].concat());
    } else {
        let mut buf = wire1;
        css.decrypt(10, &mut buf, &mut fallback).unwrap();
        assert_eq!(buf, plain1);
        let owner = if grouped {
            &css.groups[0].keys
        } else {
            &fallback
        };
        assert!(
            matches!(owner, DecryptKeys::Css { title_key } if *title_key == B),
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
    dvd_pack_header(&mut wire, crate::consts::pes_stream_id::PRIVATE_STREAM_1);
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
        css.decrypt(10, &mut buf, &mut keys(A)).unwrap();
        assert_eq!(RECRACK_ATTEMPTS.with(|c| c.get()), 6);
    }
}

#[test]
fn equal_key_bytes_do_not_merge_different_owners() {
    let wire = false_crib();
    let mut css = disc_keys(&[&[(10, 1)], &[(11, 1)]]);
    let mut buf = [wire.clone(), wire].concat();
    RECRACK_ATTEMPTS.with(|c| c.set(0));
    css.decrypt(10, &mut buf, &mut keys(A)).unwrap();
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
    css.decrypt(10, &mut buf, &mut keys(A)).unwrap();
    assert_eq!(buf, [p1, p2, p3, tail].concat());
    // Addition past u32::MAX must not wrap back into group 1 at LBA 0.
    let mut css = disc_keys(&[&[(u32::MAX, 2)], &[(0, 1)]]);
    let (b1, p1) = sector(&B, true);
    let (b2, p2) = sector(&B, false);
    let mut buf = [b1, b2].concat();
    css.decrypt(u32::MAX, &mut buf, &mut keys(A)).unwrap();
    assert_eq!(buf, [p1, p2].concat());
}

fn prepared_reader(grouped: bool, same_read: bool) {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let (title, _) = sector(&A, true);
    std::fs::write(video.join("VTS_01_1.VOB"), title).unwrap();
    let (lead, _) = sector(&A, true);
    let (wire1, plain1) = sector(&B, true);
    let (wire2, plain2) = sector(&B, false);
    // Not a VOB: no group owns it, so the disc key is the fallback.
    let name = if grouped { "VTS_01_0.VOB" } else { "EXTRA.DAT" };
    std::fs::write(video.join(name), [lead, wire1, wire2].concat()).unwrap();
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
    let extents = fs
        .file_extents(&mut image, &format!("/VIDEO_TS/{name}"))
        .unwrap();
    assert_eq!(extents.len(), 1);
    let lba = extents[0].0 + 1;
    let disc = crate::Disc {
        volume_id: String::new(),
        meta_title: None,
        format: crate::DiscFormat::Dvd,
        capacity_sectors: image.capacity_sectors(),
        capacity_bytes: u64::from(image.capacity_sectors()) * 2048,
        layers: 1,
        titles: Vec::new(),
        region: crate::disc::DiscRegion::Free,
        aacs: None,
        css: Some(crate::css::CssState {
            title_key: A,
            crack_span: None,
        }),
        encrypted: true,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: crate::ContentFormat::MpegPs,
    };
    let mut reader = crate::keys::KeyRing::none()
        .whole_disc_reader(&disc, image, None)
        .unwrap();
    if same_read {
        let mut buf = vec![0; 4096];
        assert_eq!(reader.read_sectors(lba, 2, &mut buf, false).unwrap(), 4096);
        assert_eq!(buf, [plain1, plain2].concat());
    } else {
        let mut buf = vec![0; 2048];
        assert_eq!(reader.read_sectors(lba, 1, &mut buf, false).unwrap(), 2048);
        assert_eq!(buf, plain1);
        assert_eq!(
            reader.read_sectors(lba + 1, 1, &mut buf, false).unwrap(),
            2048
        );
        assert_eq!(buf, plain2);
    }
}

#[test]
fn prepared_whole_disc_group_recovery_survives_sectors() {
    prepared_reader(true, true);
}

#[test]
fn prepared_whole_disc_group_recovery_survives_reads() {
    prepared_reader(true, false);
}

#[test]
fn prepared_whole_disc_fallback_recovery_survives_sectors() {
    prepared_reader(false, true);
}

#[test]
fn prepared_whole_disc_fallback_recovery_survives_reads() {
    prepared_reader(false, false);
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

// A whole-disc copy keys each VOB file from its own sectors: VIDEO_TS.VOB, a menu VOB and
// the title VOBs each under a different key, every one led by a crib-less pack only its own
// key opens; a clear menu passes through untouched. Live (no scanned key) and image alike.
fn per_file_keys(scanned: Option<[u8; 5]>) {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let scrambled = |key: &[u8; 5]| {
        let (w1, p1) = sector(key, false);
        let (w2, p2) = sector(key, true);
        ([w1, w2].concat(), [p1, p2].concat())
    };
    let (_, clear) = sector(&A, false);
    assert!(crate::css::scrambled_at(&clear).is_none());
    let clear = [clear.clone(), clear].concat();
    let files = [
        ("VIDEO_TS.VOB", scrambled(&C)),
        ("VTS_01_0.VOB", scrambled(&B)),
        ("VTS_01_1.VOB", scrambled(&A)),
        ("VTS_02_0.VOB", (clear.clone(), clear)),
    ];
    for (name, (wire, _)) in &files {
        std::fs::write(video.join(name), wire).unwrap();
    }
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
    let at: Vec<u32> = files
        .iter()
        .map(|(name, _)| {
            fs.file_extents(&mut image, &format!("/VIDEO_TS/{name}"))
                .unwrap()[0]
                .0
        })
        .collect();
    let disc = crate::Disc {
        volume_id: String::new(),
        meta_title: None,
        format: crate::DiscFormat::Dvd,
        capacity_sectors: image.capacity_sectors(),
        capacity_bytes: u64::from(image.capacity_sectors()) * 2048,
        layers: 1,
        titles: Vec::new(),
        region: crate::disc::DiscRegion::Free,
        aacs: None,
        css: scanned.map(|title_key| crate::css::CssState {
            title_key,
            crack_span: None,
        }),
        encrypted: true,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: crate::ContentFormat::MpegPs,
    };
    let mut reader = crate::keys::KeyRing::none()
        .whole_disc_reader(&disc, image, None)
        .unwrap();
    for ((name, (_, plain)), lba) in files.iter().zip(at) {
        let mut buf = vec![0; plain.len()];
        reader.read_sectors(lba, 2, &mut buf, false).unwrap();
        assert!(
            buf.chunks(2048)
                .all(|s| crate::css::scrambled_at(s).is_none()),
            "{name} still scrambled"
        );
        assert!(buf == *plain, "{name} not decrypted under its own key");
    }
}

#[test]
fn whole_disc_live_keys_every_vob_from_its_own_sectors() {
    per_file_keys(None);
}

#[test]
fn whole_disc_image_keys_every_vob_from_its_own_sectors() {
    per_file_keys(Some(A));
}

// A file whose crack saw only clear sectors keys a later scrambled pack from its own crib,
// and counts one no crib or verified key opens.
#[test]
fn clear_verdict_group_cracks_or_counts_a_later_scrambled_pack() {
    let mut css = disc_keys(&[&[(10, 2)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (w1, p1) = sector(&B, false);
    let (w2, p2) = sector(&B, true);
    let mut buf = [w1, w2].concat();
    css.decrypt(10, &mut buf, &mut DecryptKeys::None).unwrap();
    assert_eq!(buf, [p1, p2].concat());

    // Another file's key makes this a disc known to be encrypted.
    let mut css = disc_keys(&[&[(10, 1)], &[(20, 1)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = sector(&B, false);
    let mut buf = wire.clone();
    css.decrypt(10, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == wire);
    assert_eq!(css.take_unopened(), 1);
}

// A whole-disc copy of `files` (name, wire, plain) read back through the decrypting reader:
// `Err` when the reader refuses, else every file must come back as its plaintext.
fn whole_disc_copy(files: &[(&str, Vec<u8>, Vec<u8>)]) -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    for (name, wire, _) in files {
        std::fs::write(video.join(name), wire).unwrap();
    }
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
    let at: Vec<u32> = files
        .iter()
        .map(|(name, ..)| {
            fs.file_extents(&mut image, &format!("/VIDEO_TS/{name}"))
                .unwrap()[0]
                .0
        })
        .collect();
    let disc = crate::Disc {
        volume_id: String::new(),
        meta_title: None,
        format: crate::DiscFormat::Dvd,
        capacity_sectors: image.capacity_sectors(),
        capacity_bytes: u64::from(image.capacity_sectors()) * 2048,
        layers: 1,
        titles: Vec::new(),
        region: crate::disc::DiscRegion::Free,
        aacs: None,
        css: None,
        encrypted: true,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: crate::ContentFormat::MpegPs,
    };
    let mut reader = crate::keys::KeyRing::none().whole_disc_reader(&disc, image, None)?;
    for ((name, _, plain), lba) in files.iter().zip(at) {
        let mut buf = vec![0; plain.len()];
        reader.read_sectors(lba, (plain.len() / 2048) as u16, &mut buf, false)?;
        assert!(buf == *plain, "{name} not decrypted");
    }
    Ok(())
}

// A title VOB under `key`: one crib pack (so it cracks) then checkable packs.
fn title_vob(key: &[u8; 5], seed: u32) -> (Vec<u8>, Vec<u8>) {
    let (w, p) = sector(key, true);
    let (cw, cp) = crate::css::checkable_sectors(key, 6, seed);
    ([w, cw].concat(), [p, cp].concat())
}

// The reported disc: a menu VOB with no crib, scrambled with its title set's key, is keyed
// with that key once the key verifies on the menu's own packs (DVD Decryptor's "Using
// decryption key from File: VTS_04_1.VOB").
#[test]
fn whole_disc_menu_without_crib_takes_its_title_sets_key() {
    let (tw, tp) = title_vob(&A, 1);
    let (mw, mp) = crate::css::checkable_sectors(&A, 8, 2);
    whole_disc_copy(&[("VTS_01_1.VOB", tw, tp), ("VTS_01_0.VOB", mw, mp)]).unwrap();
}

// A crib-less menu under another title set's key is keyed with that key once it verifies.
#[test]
fn whole_disc_menu_without_crib_takes_another_title_sets_verified_key() {
    let (aw, ap) = title_vob(&A, 1);
    let (bw, bp) = title_vob(&B, 2);
    let (mw, mp) = crate::css::checkable_sectors(&A, 8, 3);
    whole_disc_copy(&[
        ("VTS_01_1.VOB", aw, ap),
        ("VTS_02_1.VOB", bw, bp),
        ("VTS_02_0.VOB", mw, mp),
    ])
    .unwrap();
}

// A crib-less menu under a key no file on the disc has is refused, never copied scrambled
// or under a key that does not verify.
#[test]
fn whole_disc_menu_under_an_unknown_key_is_refused() {
    let (aw, ap) = title_vob(&A, 1);
    let (bw, bp) = title_vob(&B, 2);
    let (mw, mp) = crate::css::checkable_sectors(&C, 8, 3);
    let r = whole_disc_copy(&[
        ("VTS_01_1.VOB", aw, ap),
        ("VTS_02_1.VOB", bw, bp),
        ("VTS_02_0.VOB", mw, mp),
    ]);
    assert!(matches!(r, Err(Error::WholeDiscKeyMissing)), "{r:?}");
}

// Read time: a group whose crack saw only clear sectors meets crib-less scrambled packs;
// another group's key that verifies on them opens them.
#[test]
fn clear_verdict_group_takes_a_verified_key_at_read_time() {
    let mut css = disc_keys(&[&[(10, 1)], &[(20, 8)]]);
    css.groups[1].keys = DecryptKeys::None;
    let (mut buf, plain) = crate::css::checkable_sectors(&A, 8, 4);
    css.decrypt(20, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == plain);
}

// A source of `n` scrambled packs, one per LBA, logging each read; `fail` picks the reads
// that error instead.
struct SampleSource {
    image: Vec<u8>,
    reads: Vec<(u32, u16)>,
    fail: fn(u32) -> Option<Error>,
    capacity: u32,
}

impl SampleSource {
    fn new(n: usize, fail: fn(u32) -> Option<Error>) -> Self {
        let (wire, _) = sector(&A, false);
        Self {
            image: wire.repeat(n),
            reads: Vec::new(),
            fail,
            capacity: 0,
        }
    }
}

impl SectorSource for SampleSource {
    fn capacity_sectors(&self) -> u32 {
        self.capacity
    }

    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        self.reads.push((lba, count));
        if let Some(e) = (self.fail)(lba) {
            return Err(e);
        }
        let (at, n) = (lba as usize * 2048, usize::from(count) * 2048);
        buf[..n].copy_from_slice(&self.image[at..at + n]);
        Ok(n)
    }
}

fn spans(list: &[(u32, u32)]) -> Vec<Extent> {
    list.iter()
        .map(|&(start_lba, sector_count)| Extent {
            start_lba,
            sector_count,
        })
        .collect()
}

fn never(_: u32) -> Option<Error> {
    None
}

// A group within SAMPLE_BATCHES batches is sampled whole, every span from its first sector.
#[test]
fn sample_reads_every_sector_of_a_small_group() {
    let mut src = SampleSource::new(400, never);
    let got = sample_scrambled(&mut src, &spans(&[(100, 10), (200, 100), (350, 1)]), None);
    assert_eq!(got.unwrap().len(), 111 * 2048, "{:?}", src.reads);
    assert_eq!(src.reads, [(100, 10), (200, 64), (264, 36), (350, 1)]);
}

// A larger group: SAMPLE_BATCHES batches from its first sector to its last, none crossing
// out of its span.
#[test]
fn sample_spreads_batches_across_a_large_groups_spans() {
    let mut src = SampleSource::new(2000, never);
    let set = spans(&[(0, 700), (800, 900)]);
    let got = sample_scrambled(&mut src, &set, None).unwrap();
    let reads = src.reads;
    assert_eq!(reads.len() as u32, SAMPLE_BATCHES, "{reads:?}");
    assert_eq!(reads[0], (0, 64));
    assert_eq!(reads.last(), Some(&(1636, 64)));
    assert!(reads.iter().any(|&(lba, _)| lba < 700) && reads.iter().any(|&(lba, _)| lba >= 800));
    for &(lba, n) in &reads {
        let end = lba + u32::from(n);
        assert!(
            set.iter()
                .any(|e| lba >= e.start_lba && end <= e.start_lba + e.sector_count)
        );
    }
    let sectors: usize = reads.iter().map(|&(_, n)| usize::from(n)).sum();
    assert_eq!(got.len(), sectors * 2048);
}

#[test]
fn sample_keeps_only_scrambled_packs() {
    let mut src = SampleSource::new(4, never);
    src.image[2048..4096].fill(0);
    let got = sample_scrambled(&mut src, &spans(&[(0, 4)]), None).unwrap();
    assert_eq!(got.len(), 3 * 2048);
}

fn disc_read(lba: u32) -> Error {
    Error::DiscRead {
        sector: u64::from(lba),
        status: None,
        sense: None,
    }
}

// A read error fails the sample only when no batch could be read; a CSS-locked read is
// no error; a Stop, polled or returned by a later read, halts.
#[test]
fn sample_read_errors_locked_reads_and_halt() {
    let mut src = SampleSource::new(2000, |lba| Some(disc_read(lba)));
    let r = sample_scrambled(&mut src, &spans(&[(0, 2000)]), None);
    assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");

    let mut src = SampleSource::new(2000, |lba| (lba > 0).then(|| disc_read(lba)));
    let got = sample_scrambled(&mut src, &spans(&[(0, 2000)]), None).unwrap();
    assert_eq!(got.len(), 64 * 2048);

    let mut src = SampleSource::new(2000, |lba| {
        Some(Error::DiscRead {
            sector: u64::from(lba),
            status: Some(2),
            sense: Some(crate::scsi::ScsiSense {
                sense_key: 0x05,
                asc: 0x6F,
                ascq: 0x03,
            }),
        })
    });
    let got = sample_scrambled(&mut src, &spans(&[(0, 2000)]), None).unwrap();
    assert!(got.is_empty());

    let mut src = SampleSource::new(2000, |lba| (lba > 0).then_some(Error::Halted));
    let r = sample_scrambled(&mut src, &spans(&[(0, 2000)]), None);
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");

    let halt = Halt::new();
    halt.cancel();
    let mut src = SampleSource::new(2000, never);
    let r = sample_scrambled(&mut src, &spans(&[(0, 2000)]), Some(&halt));
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert!(src.reads.is_empty());
}

fn group(vts: u8, key: Option<[u8; 5]>) -> Group {
    Group {
        spans: Vec::new(),
        keys: key.map_or(DecryptKeys::None, keys),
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
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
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

// A menu with its own crib keeps its own key when the title set's key does not verify on it.
#[test]
fn whole_disc_menu_with_its_own_crib_keeps_its_own_key() {
    let (tw, tp) = title_vob(&A, 1);
    let (w1, p1) = sector(&B, true);
    let (w2, p2) = sector(&B, false);
    whole_disc_copy(&[
        ("VTS_01_1.VOB", tw, tp),
        ("VTS_01_0.VOB", [w1, w2].concat(), [p1, p2].concat()),
    ])
    .unwrap();
}

// A crib-less VIDEO_TS.VOB, and a crib-less title set, take a recovered key that verifies.
#[test]
fn whole_disc_crib_less_video_ts_and_title_set_take_a_verified_key() {
    let (aw, ap) = title_vob(&A, 1);
    let (vw, vp) = crate::css::checkable_sectors(&A, 8, 5);
    let (tw, tp) = crate::css::checkable_sectors(&A, 8, 6);
    whole_disc_copy(&[
        ("VTS_01_1.VOB", aw, ap),
        ("VTS_02_1.VOB", tw, tp),
        ("VIDEO_TS.VOB", vw, vp),
    ])
    .unwrap();
}

// The title set's key is the obvious one, yet it must verify: menu packs it cannot be checked
// against (and that no other key opens) are left scrambled, with a warning naming the file.
#[test]
fn whole_disc_menu_never_takes_an_unverified_title_set_key() {
    let (tw, tp) = title_vob(&A, 1);
    let (w1, _) = sector(&C, false);
    let (w2, _) = sector(&C, false);
    let menu = [w1, w2].concat();
    let (r, ev) = crate::testlog::capture(|| {
        whole_disc_copy(&[
            ("VTS_01_1.VOB", tw, tp),
            ("VTS_01_0.VOB", menu.clone(), menu),
        ])
    });
    r.unwrap();
    // The warning names the file.
    assert!(
        ev.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "freemkv::css"
            && e.field("file") == Some("VTS_01_0.VOB")),
        "{ev:?}"
    );
}

// Read time: another group's key that cannot be checked on the packs in hand is no key.
#[test]
fn clear_verdict_group_never_takes_an_unverified_key_at_read_time() {
    let mut css = disc_keys(&[&[(10, 1)], &[(20, 2)]]);
    css.groups[1].keys = DecryptKeys::None;
    let (w1, _) = sector(&C, false);
    let (w2, _) = sector(&C, false);
    let wire = [w1, w2].concat();
    let mut buf = wire.clone();
    css.decrypt(20, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == wire);
    assert_eq!(css.take_unopened(), 2);
    assert!(matches!(css.groups[1].keys, DecryptKeys::None));
}

fn bus_fault() -> Error {
    Error::ScsiError {
        opcode: 0x28,
        status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    }
}

// A dead bus while a VOB group is keyed is the bus error, wherever it strikes; the group is
// never keyed `None`, as if its files were clear but the disc dirty.
#[test]
fn a_dead_bus_while_keying_a_group_is_the_bus_error() {
    let set = spans(&[(0, 2000)]);
    let is_bus = |e: Option<Error>| e.is_some_and(|e| e.is_scsi_transport_failure());

    // In the crack: this group has no title set to borrow a key from.
    let mut src = SampleSource::new(2000, |_| Some(bus_fault()));
    let mut lone = group(1, None);
    lone.spans = set.clone();
    let mut left = crate::css::MAX_TRIES;
    let r = key_group(&[], &lone, &mut src, None, &mut left);
    assert!(is_bus(r.err()));
    assert_eq!(src.reads.len(), 1, "{:?}", src.reads);

    // In the sample its title set's key is verified on: the crack is not tried after it.
    let titles = [group(1, Some(A))];
    let mut menu = group(1, None);
    menu.relative = Some(0);
    menu.spans = set.clone();
    let mut src = SampleSource::new(2000, |_| Some(bus_fault()));
    let r = key_group(&titles, &menu, &mut src, None, &mut left);
    assert!(is_bus(r.err()));
    assert_eq!(src.reads.len(), 1, "{:?}", src.reads);

    // Part of the sample was read first: still no sample.
    let mut src = SampleSource::new(2000, |lba| (lba > 0).then(bus_fault));
    let r = sample_scrambled(&mut src, &set, None);
    assert!(is_bus(r.err()));
    assert_eq!(src.reads.len(), 2, "{:?}", src.reads);
}

// Clear sectors up to LBA 50,000, past the crack scan's budget, then `tail`.
struct LateSource {
    tail: Vec<u8>,
}

const PAST_SAMPLE: u32 = 50_000;

impl SectorSource for LateSource {
    fn capacity_sectors(&self) -> u32 {
        PAST_SAMPLE + (self.tail.len() / 2048) as u32
    }

    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        for (i, sect) in buf[..usize::from(count) * 2048]
            .chunks_mut(2048)
            .enumerate()
        {
            sect.fill(0);
            if let Some(at) = (lba + i as u32).checked_sub(PAST_SAMPLE) {
                let at = at as usize * 2048;
                sect.copy_from_slice(&self.tail[at..at + 2048]);
            }
        }
        Ok(usize::from(count) * 2048)
    }
}

// A DVD title over `tail`, its sample all clear.
fn late_title(tail: Vec<u8>) -> impl SectorSource {
    prepared(LateSource { tail })
}

// A DVD title over the whole of `src`, prepared as a rip prepares it.
fn prepared<S: SectorSource>(src: S) -> impl SectorSource {
    let extents = spans(&[(0, src.capacity_sectors())]);
    crate::whole_disc::prepare_title(
        src,
        &extents,
        DecryptKeys::None,
        crate::sector::read_stage::ReadPolicy::Image { batch: 64 },
        crate::disc::ContentFormat::DvdPs,
        false,
        &crate::ctx::Ctx::default(),
    )
    .expect("the clear sample prepares")
}

#[test]
fn a_title_scrambled_past_the_sample_is_keyed_when_read() {
    let (bare, plain) = sector(&B, false);
    let (crib, _) = sector(&B, true);
    let mut reader = late_title([bare, crib].concat());
    let mut buf = vec![0; 2048];
    reader
        .read_sectors(PAST_SAMPLE, 1, &mut buf, false)
        .unwrap();
    assert!(buf == plain, "the late pack must be descrambled");
}

#[test]
fn a_late_scrambled_title_with_no_key_is_refused_once() {
    let (wire, _) = crate::css::checkable_sectors(&B, 4, 1);
    let mut reader = late_title(wire);
    let mut buf = vec![0; 2048];
    let r = reader.read_sectors(PAST_SAMPLE, 1, &mut buf, false);
    assert!(matches!(r, Err(Error::CssKeyMissing)), "{r:?}");
    let scans = crate::css::CRACK_SCANS.with(|n| n.get());
    let r = reader.read_sectors(PAST_SAMPLE, 1, &mut buf, false);
    assert!(matches!(r, Err(Error::CssKeyMissing)), "{r:?}");
    assert_eq!(crate::css::CRACK_SCANS.with(|n| n.get()), scans);
}

#[test]
fn a_whole_disc_copy_keys_a_file_from_its_later_packs() {
    use std::io::{Seek, SeekFrom, Write};
    let (bare, plain) = sector(&B, false);
    let (crib, _) = sector(&B, true);
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let mut vob = std::fs::File::create(video.join("VTS_01_1.VOB")).unwrap();
    vob.set_len(u64::from(PAST_SAMPLE) * 2048).unwrap();
    vob.seek(SeekFrom::End(0)).unwrap();
    vob.write_all(&[bare, crib].concat()).unwrap();
    drop(vob);
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
    let lba = fs
        .file_extents(&mut image, "/VIDEO_TS/VTS_01_1.VOB")
        .unwrap()[0]
        .0;
    let disc = crate::Disc {
        volume_id: String::new(),
        meta_title: None,
        format: crate::DiscFormat::Dvd,
        capacity_sectors: image.capacity_sectors(),
        capacity_bytes: u64::from(image.capacity_sectors()) * 2048,
        layers: 1,
        titles: Vec::new(),
        region: crate::disc::DiscRegion::Free,
        aacs: None,
        css: None,
        encrypted: true,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: crate::ContentFormat::MpegPs,
    };
    let mut reader = crate::keys::KeyRing::none()
        .whole_disc_reader(&disc, image, None)
        .unwrap();
    let mut buf = vec![0; 2048];
    reader
        .read_sectors(lba + PAST_SAMPLE, 1, &mut buf, false)
        .unwrap();
    assert!(buf == plain, "the late pack must be descrambled");
}

// Fails its first read, non-fatally; serves `image` from LBA 0 after that.
struct FailsFirst {
    image: Vec<u8>,
    failed: bool,
}

impl SectorSource for FailsFirst {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        if !std::mem::replace(&mut self.failed, true) {
            return Err(disc_read(lba));
        }
        let (at, n) = (lba as usize * 2048, usize::from(count) * 2048);
        buf[..n].copy_from_slice(&self.image[at..at + n]);
        Ok(n)
    }
}

#[test]
fn a_failed_sample_does_not_rule_out_the_title_sets_key() {
    let (image, _) = crate::css::checkable_sectors(&A, 8, 5);
    let mut src = FailsFirst {
        image,
        failed: false,
    };
    let groups = [group(1, Some(A))];
    let mut menu = group(1, None);
    menu.relative = Some(0);
    menu.spans = spans(&[(0, 8)]);
    let mut left = crate::css::MAX_TRIES;
    let got = key_group(&groups, &menu, &mut src, None, &mut left);
    assert!(
        matches!(got, Ok(Keyed::Key(k)) if k == A),
        "the title set's key verifies on the menu's packs"
    );
}

// A clear title with a stray scramble bit past the sample reads as it always did.
#[test]
fn stray_scramble_bits_past_the_sample_are_left_alone() {
    let (_, mut plain) = crate::css::checkable_sectors(&A, 4, 1);
    for pack in plain.chunks_mut(2048) {
        pack[0x14] |= 0x10;
    }
    let mut reader = late_title(plain.clone());
    let scans = crate::css::CRACK_SCANS.with(|n| n.get());
    let mut buf = vec![0; plain.len()];
    reader
        .read_sectors(PAST_SAMPLE, 4, &mut buf, false)
        .unwrap();
    assert!(buf == plain, "clear packs must pass untouched");
    assert_eq!(crate::css::CRACK_SCANS.with(|n| n.get()), scans);
}

#[test]
fn whole_disc_crib_less_title_set_takes_a_later_sets_verified_key() {
    let (cw, cp) = crate::css::checkable_sectors(&A, 8, 6);
    let (tw, tp) = title_vob(&A, 1);
    let (r, ev) = crate::testlog::capture(|| {
        whole_disc_copy(&[("VTS_01_1.VOB", cw, cp), ("VTS_02_1.VOB", tw, tp)])
    });
    r.unwrap();
    assert!(
        !ev.iter()
            .any(|e| e.level == tracing::Level::WARN && e.target == "freemkv::css"),
        "{ev:?}"
    );
}

#[test]
fn whole_disc_title_set_takes_its_menus_key() {
    let (cw, cp) = crate::css::checkable_sectors(&A, 8, 6);
    let (mw, mp) = title_vob(&A, 1);
    whole_disc_copy(&[("VTS_01_1.VOB", cw, cp), ("VTS_01_0.VOB", mw, mp)]).unwrap();
}

#[test]
fn a_late_pack_is_keyed_from_the_packs_before_it() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (mut buf, plain) = sector(&B, false);
    let mut calls = Vec::new();
    let mut scan = |rest: &[Extent]| {
        calls.push(
            rest.iter()
                .map(|e| (e.start_lba, e.sector_count))
                .collect::<Vec<_>>(),
        );
        let holds = rest
            .iter()
            .any(|e| (e.start_lba..e.start_lba + e.sector_count).contains(&150_000));
        found(holds.then_some(B))
    };
    css.decrypt_scanning(190_000, &mut buf, &mut DecryptKeys::None, &mut scan)
        .unwrap();
    assert!(buf == plain);
    assert_eq!(calls, [[(190_000, 10_000)], [(140_000, 50_000)]]);
}

// Clear up to `PAST_SAMPLE`, where one crib-less pack of `B` sits; unreadable from there to
// `PAST_HOLE`, then `tail`.
struct HoleSource {
    tail: Vec<u8>,
}

const PAST_HOLE: u32 = 110_000;

impl SectorSource for HoleSource {
    fn capacity_sectors(&self) -> u32 {
        PAST_HOLE + (self.tail.len() / 2048) as u32
    }

    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        if lba < PAST_HOLE && lba + u32::from(count) > PAST_SAMPLE + 1 {
            return Err(disc_read(lba));
        }
        for (i, sect) in buf[..usize::from(count) * 2048]
            .chunks_mut(2048)
            .enumerate()
        {
            sect.fill(0);
            let at = lba + i as u32;
            if at == PAST_SAMPLE {
                sect.copy_from_slice(&sector(&B, false).0);
            } else if let Some(at) = at.checked_sub(PAST_HOLE) {
                let at = at as usize * 2048;
                sect.copy_from_slice(&self.tail[at..at + 2048]);
            }
        }
        Ok(usize::from(count) * 2048)
    }
}

#[test]
fn a_rest_scan_cut_by_damage_is_repeated_past_it() {
    let (bare, plain) = sector(&B, false);
    let (crib, _) = sector(&B, true);
    assert_eq!(
        crate::css::verify::raw_verdict([bare.as_slice()]),
        Verdict::Inconclusive
    );
    let mut reader = prepared(HoleSource {
        tail: [bare.clone(), crib].concat(),
    });
    let mut buf = vec![0; 2048];
    reader
        .read_sectors(PAST_SAMPLE, 1, &mut buf, false)
        .unwrap();
    assert!(buf == bare, "nothing opens or condemns the pack");
    reader.read_sectors(PAST_HOLE, 1, &mut buf, false).unwrap();
    assert!(buf == plain, "the pack past the damage must be descrambled");
}

// Four clear packs with stray scramble bits.
fn stray_packs() -> Vec<u8> {
    let (_, mut plain) = crate::css::checkable_sectors(&A, 4, 1);
    for pack in plain.chunks_mut(2048) {
        pack[0x14] |= 0x10;
    }
    plain
}

#[test]
fn a_whole_disc_read_leaves_stray_scramble_bits_alone() {
    let mut css = disc_keys(&[&[(10, 4)]]);
    css.groups[0].keys = DecryptKeys::None;
    let mut buf = stray_packs();
    css.decrypt(10, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == stray_packs());
    assert!(matches!(css.groups[0].keys, DecryptKeys::None));
}

#[test]
fn whole_disc_copy_of_a_clear_file_with_stray_bits_in_its_sample() {
    let stray = stray_packs();
    whole_disc_copy(&[("VTS_01_1.VOB", stray.clone(), stray)]).unwrap();
}

// Past the 512 sectors a key is verified on, placed between its first two batches.
#[test]
fn whole_disc_copy_of_a_large_clear_file_with_stray_bits_off_the_sample() {
    let mut vob = vec![0; 1024 * 2048];
    vob[64 * 2048..68 * 2048].copy_from_slice(&stray_packs());
    whole_disc_copy(&[("VTS_01_1.VOB", vob.clone(), vob)]).unwrap();
}

#[test]
fn stray_bits_are_no_scramble_evidence() {
    let outcome = |image: Vec<u8>| {
        let n = (image.len() / 2048) as u32;
        let mut src = SampleSource::new(0, never);
        src.image = image;
        crate::css::crack_key_outcome(&mut src, &spans(&[(0, n)]), CRACK_BATCH_SECTORS, None)
    };
    let got = outcome(stray_packs());
    assert!(
        matches!(got, crate::css::CrackOutcome::Unencrypted),
        "{got:?}"
    );
    // Ciphertext beside them still counts.
    let cipher = crate::css::checkable_sectors(&B, 1, 9).0;
    let got = outcome([stray_packs(), cipher].concat());
    assert!(got.is_scrambled_uncracked(), "{got:?}");
}

#[test]
fn whole_disc_title_set_no_later_key_opens_is_refused() {
    let (cw, cp) = crate::css::checkable_sectors(&C, 8, 6);
    let (tw, tp) = title_vob(&A, 1);
    let r = whole_disc_copy(&[("VTS_01_1.VOB", cw, cp), ("VTS_02_1.VOB", tw, tp)]);
    assert!(matches!(r, Err(Error::WholeDiscKeyMissing)), "{r:?}");
}

#[test]
fn a_stray_pack_does_not_hide_the_loss_beside_it() {
    let mut css = disc_keys(&[&[(10, 2)], &[(20, 1)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = sector(&B, false);
    let wire = [stray_packs()[..2048].to_vec(), wire].concat();
    let mut buf = wire.clone();
    css.decrypt(10, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == wire);
    assert_eq!(css.take_unopened(), 1);
}

#[test]
fn a_stray_pack_does_not_hide_a_titles_ciphertext() {
    let (bare, plain) = sector(&B, false);
    let (crib, _) = sector(&B, true);
    let mut reader = late_title([stray_packs()[..2048].to_vec(), bare, crib].concat());
    let mut buf = vec![0; 2 * 2048];
    reader
        .read_sectors(PAST_SAMPLE, 2, &mut buf, false)
        .unwrap();
    assert!(
        buf[2048..] == plain,
        "the scrambled pack must be descrambled"
    );
}

#[test]
fn a_few_unjudged_packs_are_no_scramble_evidence() {
    let outcome = |image: Vec<u8>| {
        let n = (image.len() / 2048) as u32;
        let mut src = SampleSource::new(0, never);
        src.image = image;
        crate::css::crack_key_outcome(&mut src, &spans(&[(0, n)]), CRACK_BATCH_SECTORS, None)
    };
    let (pack, _) = sector(&B, false);
    assert_eq!(
        crate::css::verify::raw_verdict([pack.as_slice()]),
        Verdict::Inconclusive
    );
    let clear = vec![0u8; 8 * 2048];
    let got = outcome([clear.clone(), pack.clone(), clear].concat());
    assert!(
        matches!(got, crate::css::CrackOutcome::Unencrypted),
        "{got:?}"
    );
    let got = outcome(pack.repeat(4));
    assert!(got.is_scrambled_uncracked(), "{got:?}");
}

// The menu's scrambled packs sit between the sampled batches; only its crack scan meets them.
#[test]
fn a_menus_packs_off_the_sample_still_take_the_title_sets_key() {
    let mut menu = vec![0; 1024 * 2048];
    menu[64 * 2048..72 * 2048].copy_from_slice(&crate::css::checkable_sectors(&A, 8, 2).0);
    let css =
        disc_keys_of(&[("VTS_01_1.VOB", title_vob(&A, 1).0), ("VTS_01_0.VOB", menu)]).unwrap();
    assert_eq!(css_key(&css.groups[1].keys), Some(A));
}

#[test]
fn a_scanned_key_that_fails_on_the_packs_in_hand_is_not_used() {
    let mut css = disc_keys(&[&[(10, 8)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = crate::css::checkable_sectors(&C, 8, 4);
    let mut buf = wire.clone();
    css.decrypt_scanning(10, &mut buf, &mut DecryptKeys::None, &mut |_| {
        found(Some(B))
    })
    .unwrap();
    assert!(buf == wire);
    assert_eq!(css.take_unopened(), 8);
    assert!(matches!(css.groups[0].keys, DecryptKeys::None));
}

// One pack nothing can judge, on a disc with no other sign of CSS: as the title path does.
#[test]
fn a_lone_unjudged_pack_on_a_clear_disc_is_passed_as_it_is() {
    let mut css = disc_keys(&[&[(10, 1)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = sector(&B, false);
    let mut buf = wire.clone();
    let mut scans = 0;
    let (r, events) = crate::testlog::capture(|| -> Result<()> {
        let mut scan = |_: &[Extent]| {
            scans += 1;
            found(None)
        };
        css.decrypt_scanning(10, &mut buf, &mut DecryptKeys::None, &mut scan)?;
        css.decrypt_scanning(10, &mut buf, &mut DecryptKeys::None, &mut scan)
    });
    r.unwrap();
    assert!(buf == wire);
    assert_eq!(scans, 2, "the second read scans no more");
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "freemkv::css")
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
        assert_eq!(crate::css::verify::raw_verdict([pack]), Verdict::Pass);
    }
    let mut css = disc_keys(&[&[(10, 4)]]);
    css.groups[0].keys = DecryptKeys::None;
    let mut buf = clear.clone();
    crate::css::CRIB_SEARCHES.with(|n| n.set(0));
    css.decrypt(10, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == clear);
    assert_eq!(crate::css::CRIB_SEARCHES.with(|n| n.get()), 0);
}

// The key found further on does not open the packs in hand.
#[test]
fn a_late_title_key_that_fails_on_the_packs_in_hand_is_kept_for_the_packs_after_them() {
    let (bare, _) = crate::css::checkable_sectors(&B, 4, 1);
    let (next, plain) = sector(&A, true);
    let mut reader = late_title([bare, next].concat());
    let mut buf = vec![0xAA; 4 * 2048];
    reader
        .read_sectors(PAST_SAMPLE, 4, &mut buf, false)
        .unwrap();
    assert!(buf.iter().all(|&b| b == 0), "no key opens them: blanked");
    reader
        .read_sectors(PAST_SAMPLE + 4, 1, &mut buf[..2048], false)
        .unwrap();
    assert!(buf[..2048] == plain);
}

// Its sample is clear and the disc's scan budget is spent before it: the scrambled packs the
// sample meets still take the key a later title set cracks.
#[test]
fn a_crib_less_set_past_the_budget_takes_another_sets_key() {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let clear = std::fs::File::create(video.join("VTS_01_1.VOB")).unwrap();
    clear.set_len(u64::from(PAST_SAMPLE) * 2048).unwrap();
    drop(clear);
    let (wire, plain) = crate::css::checkable_sectors(&A, 8, 2);
    let mut late = vec![0; 2048 * 2048];
    late[1133 * 2048..1141 * 2048].copy_from_slice(&wire);
    std::fs::write(video.join("VTS_02_1.VOB"), late).unwrap();
    std::fs::write(video.join("VTS_03_1.VOB"), title_vob(&A, 1).0).unwrap();
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
    let lba = fs
        .file_extents(&mut image, "/VIDEO_TS/VTS_02_1.VOB")
        .unwrap()[0]
        .0;
    let mut css = DiscKeys::new(&fs, &mut image, None).unwrap();
    let mut buf = vec![0; plain.len()];
    image.read_sectors(lba + 1133, 8, &mut buf, false).unwrap();
    css.decrypt(lba + 1133, &mut buf, &mut DecryptKeys::None)
        .unwrap();
    assert!(buf == plain);
}

// The key found further on is for the ciphertext beside the stray bits, which no key opens.
#[test]
fn a_stray_pack_does_not_hide_a_files_ciphertext() {
    let mut css = disc_keys(&[&[(10, 2)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (wire, plain) = sector(&B, false);
    let stray = stray_packs()[..2048].to_vec();
    let mut buf = [stray, wire].concat();
    css.decrypt_scanning(10, &mut buf, &mut DecryptKeys::None, &mut |_| {
        found(Some(B))
    })
    .unwrap();
    assert!(buf[2048..] == plain);
}

// Reads in `bad` fail; the rest is `image`.
struct BadStart {
    image: crate::DirImage,
    bad: std::ops::Range<u32>,
}

impl SectorSource for BadStart {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        let bad = self.bad.start.max(lba)..self.bad.end.min(lba + u32::from(count));
        if !bad.is_empty() {
            return Err(disc_read(lba));
        }
        self.image.read_sectors(lba, count, buf, r)
    }
}

// Past the disc's scan budget, a set whose first sectors are lost still takes a later set's key.
#[test]
fn a_set_past_the_budget_with_a_damaged_start_takes_a_later_sets_key() {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let clear = std::fs::File::create(video.join("VTS_01_1.VOB")).unwrap();
    clear.set_len(u64::from(PAST_SAMPLE) * 2048).unwrap();
    drop(clear);
    let mut late = vec![0; 2048 * 2048];
    late[1133 * 2048..1141 * 2048].copy_from_slice(&crate::css::checkable_sectors(&A, 8, 2).0);
    std::fs::write(video.join("VTS_02_1.VOB"), late).unwrap();
    std::fs::write(video.join("VTS_03_1.VOB"), title_vob(&A, 1).0).unwrap();
    let mut image = crate::DirImage::open(dir.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut image).unwrap();
    let lba = fs
        .file_extents(&mut image, "/VIDEO_TS/VTS_02_1.VOB")
        .unwrap()[0]
        .0;
    let mut src = BadStart {
        image,
        bad: lba..lba + 1024,
    };
    let css = DiscKeys::new(&fs, &mut src, None).unwrap();
    assert_eq!(css_key(&css.groups[1].keys), Some(A));
}

// A failed read of an image file.
fn io_error() -> Error {
    Error::IoError {
        source: std::io::ErrorKind::Other.into(),
    }
}

// In an image an `IoError` is one bad range; from a drive, which states no capacity, it ends
// the scan.
#[test]
fn a_bad_range_in_an_image_does_not_end_the_key_scan() {
    let run = |capacity: u32| {
        let mut src = SampleSource::new(200, |lba| (lba == 0).then(io_error));
        src.image[100 * 2048..101 * 2048].copy_from_slice(&sector(&A, true).0);
        src.capacity = capacity;
        let mut lone = group(1, None);
        lone.spans = spans(&[(0, 200)]);
        let mut left = crate::css::MAX_TRIES;
        let got = key_group(&[], &lone, &mut src, None, &mut left);
        (got, src.reads.len())
    };
    let (got, _) = run(200);
    assert!(
        matches!(got, Ok(Keyed::Key(k)) if k == A),
        "{:?}",
        got.err()
    );
    let (got, reads) = run(0);
    assert!(matches!(got, Err(Error::IoError { .. })));
    assert_eq!(reads, 1);
}

#[test]
fn an_unreadable_image_range_gives_no_rest_key() {
    let mut src = SampleSource::new(200, |_| Some(io_error()));
    src.capacity = 200;
    let got = crate::css::crack_rest(&mut src, &spans(&[(0, 200)]), 64, None);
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
    image: crate::DirImage,
    reads: Vec<(u32, u16)>,
}

impl SectorSource for ReadLog {
    fn capacity_sectors(&self) -> u32 {
        self.image.capacity_sectors()
    }

    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        self.reads.push((lba, count));
        self.image.read_sectors(lba, count, buf, r)
    }
}

// A set no key is cracked from is sampled once, for its own look and the later one.
#[test]
fn a_locked_sets_sample_is_read_once() {
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let locked = crate::css::checkable_sectors(&A, 8, 5).0;
    std::fs::write(video.join("VTS_01_1.VOB"), locked).unwrap();
    std::fs::write(video.join("VTS_02_1.VOB"), title_vob(&A, 1).0).unwrap();
    let mut src = ReadLog {
        image: crate::DirImage::open(dir.path()).unwrap(),
        reads: Vec::new(),
    };
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let lba = fs.file_extents(&mut src, "/VIDEO_TS/VTS_01_1.VOB").unwrap()[0].0;
    src.reads.clear();
    let css = DiscKeys::new(&fs, &mut src, None).unwrap();
    assert_eq!(css_key(&css.groups[0].keys), Some(A));
    let covering = src
        .reads
        .iter()
        .filter(|&&(at, n)| at <= lba && lba < at + u32::from(n))
        .count();
    assert_eq!(
        covering, 2,
        "the crack scan and one sample: {:?}",
        src.reads
    );
}

// Damage that cuts a key scan short proves no key missing: the packs stay as they are,
// counted. A scan that can read enough still refuses.
#[test]
fn a_scan_cut_short_by_damage_does_not_end_the_copy() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let wire = crate::css::checkable_sectors(&C, 8, 1).0;
    let past = u64::from(PAST_SAMPLE) * 2048;
    let mut vob = std::fs::File::create(video.join("VTS_01_1.VOB")).unwrap();
    vob.set_len(past + (8 + 5_000) * 2048).unwrap();
    vob.seek(SeekFrom::Start(past)).unwrap();
    vob.write_all(&wire).unwrap();
    drop(vob);

    let read = |damaged: u32| {
        let mut image = crate::DirImage::open(dir.path()).unwrap();
        let fs = crate::udf::read_filesystem(&mut image).unwrap();
        let lba = fs
            .file_extents(&mut image, "/VIDEO_TS/VTS_01_1.VOB")
            .unwrap()[0]
            .0;
        let capacity = image.capacity_sectors();
        let disc = crate::Disc {
            volume_id: String::new(),
            meta_title: None,
            format: crate::DiscFormat::Dvd,
            capacity_sectors: capacity,
            capacity_bytes: u64::from(capacity) * 2048,
            layers: 1,
            titles: Vec::new(),
            region: crate::disc::DiscRegion::Free,
            aacs: None,
            css: None,
            encrypted: true,
            aacs_error: None,
            css_error: None,
            layer_map: None,
            content_format: crate::ContentFormat::MpegPs,
        };
        let bad = lba + PAST_SAMPLE + 8;
        let src = BadStart {
            image,
            bad: bad..bad + damaged,
        };
        let mut reader = crate::sector::DecryptingSectorSource::new(src, DecryptKeys::None)
            .with_disc_css(&disc, None)
            .unwrap();
        let mut buf = vec![0; 8 * 2048];
        let got = reader.read_sectors(lba + PAST_SAMPLE, 8, &mut buf, false);
        (got, buf, reader.blanked_bytes())
    };
    let (got, buf, lost) = read(5_000);
    assert!(got.is_ok(), "{got:?}");
    assert!(buf == wire);
    assert_eq!(lost, 8 * 2048);
    let (got, ..) = read(0);
    assert!(matches!(got, Err(Error::WholeDiscKeyMissing)), "{got:?}");
}

#[test]
fn a_group_is_scanned_again_right_past_the_last_scan() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = sector(&B, false);
    let calls = std::cell::Cell::new(0);
    let mut scan = |_: &[Extent]| {
        calls.set(calls.get() + 1);
        found(None)
    };
    let mut buf = wire.clone();
    css.decrypt_scanning(60_000, &mut buf, &mut DecryptKeys::None, &mut scan)
        .unwrap();
    let first = calls.get();
    css.decrypt_scanning(110_000, &mut buf, &mut DecryptKeys::None, &mut scan)
        .unwrap();
    assert!(calls.get() > first, "the sector was not tried yet");
}

#[test]
fn a_damaged_pack_does_not_cost_its_file_the_scanned_key() {
    let mut css = disc_keys(&[&[(10, 8)]]);
    css.groups[0].keys = DecryptKeys::None;
    let (mut buf, plain) = crate::css::checkable_sectors(&B, 8, 1);
    buf[..2048].copy_from_slice(&crate::css::checkable_sectors(&C, 1, 2).0);
    css.decrypt_scanning(10, &mut buf, &mut DecryptKeys::None, &mut |_| {
        found(Some(B))
    })
    .unwrap();
    assert_eq!(css_key(&css.groups[0].keys), Some(B));
    assert!(buf[2048..] == plain[2048..]);
}

// The scan's key does not open the damaged pack in hand, but opens the next one.
#[test]
fn a_key_met_past_a_damaged_pack_is_kept() {
    let mut css = disc_keys(&[&[(10, 2)]]);
    css.groups[0].keys = DecryptKeys::None;
    let wire = crate::css::checkable_sectors(&C, 1, 1).0;
    let mut buf = wire.clone();
    let mut scans = 0;
    let mut scan = |_: &[Extent]| {
        scans += 1;
        found(Some(B))
    };
    css.decrypt_scanning(10, &mut buf, &mut DecryptKeys::None, &mut scan)
        .unwrap();
    assert!(buf == wire);
    assert_eq!(css.take_unopened(), 1);
    let (mut next, plain) = sector(&B, false);
    css.decrypt_scanning(11, &mut next, &mut DecryptKeys::None, &mut scan)
        .unwrap();
    assert!(next == plain);
    assert_eq!(scans, 2);
}

#[test]
fn a_lone_damaged_pack_in_a_clear_file_does_not_refuse_the_disc() {
    let mut vob = vec![0; 1024 * 2048];
    vob[64 * 2048..65 * 2048].copy_from_slice(&crate::css::checkable_sectors(&C, 1, 1).0);
    whole_disc_copy(&[("VTS_01_1.VOB", vob.clone(), vob)]).unwrap();
}

// Sectors a scan could not read are read again by the scan back from a later pack.
#[test]
fn a_cut_short_scan_is_repeated_right_past_it() {
    let mut css = disc_keys(&[&[(0, 200_000)]]);
    css.groups[0].keys = DecryptKeys::None;
    let wire = crate::css::checkable_sectors(&C, 1, 1).0;
    let mut calls = Vec::new();
    let mut scan = |rest: &[Extent]| {
        calls.push(
            rest.iter()
                .map(|e| (e.start_lba, e.sector_count))
                .collect::<Vec<_>>(),
        );
        found(None).map(|s| Search {
            looked: false,
            missed: true,
            ..s
        })
    };
    for at in [60_000, 110_000] {
        css.decrypt_scanning(at, &mut wire.clone(), &mut DecryptKeys::None, &mut scan)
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
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = sector(&B, false);
    let mut calls = Vec::new();
    let mut scan = |rest: &[Extent]| {
        calls.push(
            rest.iter()
                .map(|e| (e.start_lba, e.sector_count))
                .collect::<Vec<_>>(),
        );
        found(None)
    };
    for at in [60_000, 110_000] {
        css.decrypt_scanning(at, &mut wire.clone(), &mut DecryptKeys::None, &mut scan)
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
    let other = crate::css::checkable_sectors(&C, 1, 3).0;
    let stray = stray_packs()[2048..4096].to_vec();
    for bad in [other, stray] {
        let mut menu = crate::css::checkable_sectors(&A, 20, 2).0;
        menu[5 * 2048..6 * 2048].copy_from_slice(&bad);
        let css =
            disc_keys_of(&[("VTS_01_1.VOB", title_vob(&A, 1).0), ("VTS_01_0.VOB", menu)]).unwrap();
        assert_eq!(css_key(&css.groups[1].keys), Some(A));
    }
}

#[test]
fn the_pass_through_warning_says_if_the_search_was_whole() {
    let mut reader = prepared(HoleSource {
        tail: vec![0; 2048],
    });
    let mut buf = vec![0; 2048];
    let (r, events) =
        crate::testlog::capture(|| reader.read_sectors(PAST_SAMPLE, 1, &mut buf, false));
    r.unwrap();
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "freemkv::css"
            && e.field("looked") == Some("false")),
        "{events:?}"
    );
}

#[test]
fn packs_a_files_key_does_not_open_stay_scrambled_and_count() {
    let mut css = disc_keys(&[&[(10, 3)]]);
    let (first, first_plain) = crate::css::checkable_sectors(&A, 1, 1);
    let foreign = crate::css::checkable_sectors(&C, 1, 2).0;
    let (last, last_plain) = crate::css::checkable_sectors(&A, 1, 3);
    let mut buf = [first, foreign.clone(), last].concat();
    css.decrypt(10, &mut buf, &mut DecryptKeys::None).unwrap();
    assert!(buf == [first_plain, foreign, last_plain].concat());
    assert_eq!(css.take_unopened(), 1);
}

// A whole-disc copy never hands on a pack it counts as lost still scrambled, wherever no key
// opens it; the packs beside it stay as they are.
#[test]
fn packs_counted_as_lost_are_blanked() {
    let hole = vec![0u8; 2048];
    let foreign = crate::css::checkable_sectors(&C, 1, 2).0;
    let none = &mut DecryptKeys::None;

    // The file's own key does not open it.
    let mut css = disc_keys(&[&[(10, 2)]]);
    let (wire, plain) = crate::css::checkable_sectors(&A, 1, 1);
    let mut buf = [wire, foreign.clone()].concat();
    css.decrypt(10, &mut buf, none).unwrap();
    assert!(buf == [plain, hole.clone()].concat());
    assert_eq!(css.take_unopened(), 1);

    // No key is found for the file; the pack with stray bits is not lost.
    let mut css = disc_keys(&[&[(10, 2)], &[(20, 1)]]);
    css.groups[0].keys = DecryptKeys::None;
    let stray = stray_packs()[..2048].to_vec();
    let mut buf = [stray.clone(), foreign.clone()].concat();
    let (r, events) = crate::testlog::capture(|| css.decrypt(10, &mut buf, none));
    r.unwrap();
    assert!(buf == [stray, hole.clone()].concat());
    assert_eq!(css.take_unopened(), 1);
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "freemkv::css"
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
    css.groups[0].keys = DecryptKeys::None;
    let (wire, _) = sector(&B, false);
    let calls = std::cell::Cell::new(0);
    let mut scan = |_: &[Extent]| {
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
        css.decrypt_scanning(at, &mut buf, &mut DecryptKeys::None, &mut scan)
            .unwrap();
        assert!(buf == wire);
        assert_eq!(css.take_unopened(), 1, "at {at}");
        assert_eq!(calls.get(), 2, "at {at}");
    }
}

// A drive that cannot read any of these sectors of a folder image.
struct BadSectors {
    image: crate::DirImage,
    bad: Vec<u32>,
}

impl SectorSource for BadSectors {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        let read = lba..lba + u32::from(count);
        if self.bad.iter().any(|at| read.contains(at)) {
            return Err(disc_read(lba));
        }
        self.image.read_sectors(lba, count, buf, r)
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
        locked[64 * 2048..72 * 2048].copy_from_slice(&crate::css::checkable_sectors(&A, 8, 2).0);
        let (keyed_name, locked_name) = match locked_first {
            false => ("VTS_01_1.VOB", "VTS_02_1.VOB"),
            true => ("VTS_02_1.VOB", "VTS_01_1.VOB"),
        };
        std::fs::write(video.join(keyed_name), title_vob(&A, 1).0).unwrap();
        std::fs::write(video.join(locked_name), locked).unwrap();
        let mut image = crate::DirImage::open(dir.path()).unwrap();
        let fs = crate::udf::read_filesystem(&mut image).unwrap();
        let path = format!("/VIDEO_TS/{locked_name}");
        let lba = fs.file_extents(&mut image, &path).unwrap()[0].0;
        let bad = [0, 137, 274, 411, 548, 685, 822, 960].map(|n| lba + n);
        let mut src = BadSectors {
            image,
            bad: bad.to_vec(),
        };
        let css = DiscKeys::new(&fs, &mut src, None).expect("the kept packs prove the key");
        let locked_group = usize::from(!locked_first);
        assert_eq!(css_key(&css.groups[locked_group].keys), Some(A));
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
        let mut image = crate::DirImage::open(dir.path()).unwrap();
        let fs = crate::udf::read_filesystem(&mut image).unwrap();
        let path = "/VIDEO_TS/VTS_05_1.VOB";
        let lba = fs.file_extents(&mut image, path).unwrap()[0].0;
        let bad = bad_at.iter().map(|n| lba + n).collect();
        let mut src = BadSectors { image, bad };
        DiscKeys::new(&fs, &mut src, None).map(|_| ())
    };
    // One sector in each of the first six scan batches: most of the VOB is not read.
    assert!(keys_with(&[0, 64, 128, 192, 256, 320]).is_ok());
    // Read whole, its key is missing.
    assert!(matches!(keys_with(&[]), Err(Error::WholeDiscKeyMissing)));
}

// A pack opened by its own key shows that the disc has CSS: later packs no key opens are lost.
#[test]
fn packs_opened_one_by_one_prove_css() {
    let mut css = disc_keys(&[&[(10_000, 10)]]);
    css.groups[0].keys = DecryptKeys::None;
    css.hidden = Some(Hidden {
        opened: Default::default(),
        scans: Default::default(),
        end: 0,
        proven: false,
    });
    let mut scan = |_: &[Extent]| found(None);
    let mut run = [
        sector(&A, true).0,
        crate::css::checkable_sectors(&C, 1, 2).0,
    ]
    .concat();
    css.decrypt_hidden(100, &mut run, &DecryptKeys::None, &mut scan)
        .unwrap();
    assert_eq!(css.take_unopened(), 1);
    let wire = [sector(&B, false).0, sector(&B, false).0].concat();
    let mut run = wire.clone();
    css.decrypt_hidden(20_000, &mut run, &DecryptKeys::None, &mut scan)
        .unwrap();
    assert_eq!(css.take_unopened(), 2);
    assert!(run == wire);
}
