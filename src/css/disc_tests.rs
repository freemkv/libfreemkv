//! The keys of a whole DVD and of a title, through the readers of this crate.

use super::*;
use crate::css::verify::Verdict;
use crate::error::Result;
use ::css::test_util::{sector, stray_packs, title_vob};

const A: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
const B: [u8; 5] = [0x07, 0x5A, 0xC3, 0x10, 0x88];
const C: [u8; 5] = [0x13, 0x9D, 0x51, 0x6A, 0x2C];

fn disc_read(lba: u32) -> Error {
    Error::DiscRead {
        sector: u64::from(lba),
        status: None,
        sense: None,
    }
}

// A DVD title over the whole of `src`, prepared as a rip prepares it.
fn prepared<S: SectorSource>(src: S) -> impl SectorSource {
    let extents = [crate::test_util::parts::extent(0, src.capacity_sectors())];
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
        css: Some(CssState {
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
    assert!(scrambled_at(&clear).is_none());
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
        css: scanned.map(|title_key| CssState {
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
            buf.chunks(2048).all(|s| scrambled_at(s).is_none()),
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

// The reported disc: a menu VOB with no crib, scrambled with its title set's key, is keyed
// with that key once the key verifies on the menu's own packs (DVD Decryptor's "Using
// decryption key from File: VTS_04_1.VOB").
#[test]
fn whole_disc_menu_without_crib_takes_its_title_sets_key() {
    let (tw, tp) = title_vob(&A, 1);
    let (mw, mp) = checkable_sectors(&A, 8, 2);
    whole_disc_copy(&[("VTS_01_1.VOB", tw, tp), ("VTS_01_0.VOB", mw, mp)]).unwrap();
}

// A crib-less menu under another title set's key is keyed with that key once it verifies.
#[test]
fn whole_disc_menu_without_crib_takes_another_title_sets_verified_key() {
    let (aw, ap) = title_vob(&A, 1);
    let (bw, bp) = title_vob(&B, 2);
    let (mw, mp) = checkable_sectors(&A, 8, 3);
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
    let (mw, mp) = checkable_sectors(&C, 8, 3);
    let r = whole_disc_copy(&[
        ("VTS_01_1.VOB", aw, ap),
        ("VTS_02_1.VOB", bw, bp),
        ("VTS_02_0.VOB", mw, mp),
    ]);
    assert!(matches!(r, Err(Error::WholeDiscKeyMissing)), "{r:?}");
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
    let (vw, vp) = checkable_sectors(&A, 8, 5);
    let (tw, tp) = checkable_sectors(&A, 8, 6);
    whole_disc_copy(&[
        ("VTS_01_1.VOB", aw, ap),
        ("VTS_02_1.VOB", tw, tp),
        ("VIDEO_TS.VOB", vw, vp),
    ])
    .unwrap();
}

// The title set's key is the obvious one, yet it must verify: menu packs it cannot be checked
// against (and that no other key opens) are blanked, with a warning naming the file.
#[test]
fn whole_disc_menu_never_takes_an_unverified_title_set_key() {
    let (tw, tp) = title_vob(&A, 1);
    let (w1, _) = sector(&C, false);
    let (w2, _) = sector(&C, false);
    let menu = [w1, w2].concat();
    let blank = vec![0; menu.len()];
    let (r, ev) = crate::testlog::capture(|| {
        whole_disc_copy(&[("VTS_01_1.VOB", tw, tp), ("VTS_01_0.VOB", menu, blank)])
    });
    r.unwrap();
    // The warning names the file.
    assert!(
        ev.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "css"
            && e.field("file") == Some("VTS_01_0.VOB")),
        "{ev:?}"
    );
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
    let (wire, _) = checkable_sectors(&B, 4, 1);
    let mut reader = late_title(wire);
    let mut buf = vec![0; 2048];
    let r = reader.read_sectors(PAST_SAMPLE, 1, &mut buf, false);
    assert!(matches!(r, Err(Error::CssKeyMissing)), "{r:?}");
    let scans = CRACK_SCANS.with(|n| n.get());
    let r = reader.read_sectors(PAST_SAMPLE, 1, &mut buf, false);
    assert!(matches!(r, Err(Error::CssKeyMissing)), "{r:?}");
    assert_eq!(CRACK_SCANS.with(|n| n.get()), scans);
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

// A clear title with a stray scramble bit past the sample reads as it always did.
#[test]
fn stray_scramble_bits_past_the_sample_are_left_alone() {
    let (_, mut plain) = checkable_sectors(&A, 4, 1);
    for pack in plain.chunks_mut(2048) {
        pack[0x14] |= 0x10;
    }
    let mut reader = late_title(plain.clone());
    let scans = CRACK_SCANS.with(|n| n.get());
    let mut buf = vec![0; plain.len()];
    reader
        .read_sectors(PAST_SAMPLE, 4, &mut buf, false)
        .unwrap();
    assert!(buf == plain, "clear packs must pass untouched");
    assert_eq!(CRACK_SCANS.with(|n| n.get()), scans);
}

#[test]
fn whole_disc_crib_less_title_set_takes_a_later_sets_verified_key() {
    let (cw, cp) = checkable_sectors(&A, 8, 6);
    let (tw, tp) = title_vob(&A, 1);
    let (r, ev) = crate::testlog::capture(|| {
        whole_disc_copy(&[("VTS_01_1.VOB", cw, cp), ("VTS_02_1.VOB", tw, tp)])
    });
    r.unwrap();
    assert!(
        !ev.iter()
            .any(|e| e.level == tracing::Level::WARN && e.target.ends_with("css")),
        "{ev:?}"
    );
}

#[test]
fn whole_disc_title_set_takes_its_menus_key() {
    let (cw, cp) = checkable_sectors(&A, 8, 6);
    let (mw, mp) = title_vob(&A, 1);
    whole_disc_copy(&[("VTS_01_1.VOB", cw, cp), ("VTS_01_0.VOB", mw, mp)]).unwrap();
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
fn whole_disc_title_set_no_later_key_opens_is_refused() {
    let (cw, cp) = checkable_sectors(&C, 8, 6);
    let (tw, tp) = title_vob(&A, 1);
    let r = whole_disc_copy(&[("VTS_01_1.VOB", cw, cp), ("VTS_02_1.VOB", tw, tp)]);
    assert!(matches!(r, Err(Error::WholeDiscKeyMissing)), "{r:?}");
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

// The key found further on does not open the packs in hand.
#[test]
fn a_late_title_key_that_fails_on_the_packs_in_hand_is_kept_for_the_packs_after_them() {
    let (bare, _) = checkable_sectors(&B, 4, 1);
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

// Damage that cuts a key scan short proves no key missing: the packs are blanked and
// counted. A scan that can read enough still refuses.
#[test]
fn a_scan_cut_short_by_damage_does_not_end_the_copy() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("VIDEO_TS");
    std::fs::create_dir(&video).unwrap();
    let wire = checkable_sectors(&C, 8, 1).0;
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
    assert!(buf == [0; 8 * 2048]);
    assert_eq!(lost, 8 * 2048);
    let (got, ..) = read(0);
    assert!(matches!(got, Err(Error::WholeDiscKeyMissing)), "{got:?}");
}

#[test]
fn a_lone_sealed_pack_in_a_clear_file_is_blanked_and_does_not_refuse_the_disc() {
    let blank = vec![0; 1024 * 2048];
    let mut vob = blank.clone();
    vob[64 * 2048..65 * 2048].copy_from_slice(&checkable_sectors(&C, 1, 1).0);
    whole_disc_copy(&[("VTS_01_1.VOB", vob, blank)]).unwrap();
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
