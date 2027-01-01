//! Key acquisition on damaged, multi-key, HD DVD and partly clear discs: which verdict a piece
//! gets, what a source is asked, and what a refusal names.

use super::*;
use crate::keysource::MIN_SAMPLE_UNITS;

fn titles(t: &[usize]) -> KeyScope {
    KeyScope::Titles(t.to_vec())
}

fn resolve_from(
    fx: &Fx,
    src: &mut dyn SectorSource,
    scope: KeyScope,
    specs: &[Spec],
) -> Result<KeyRing> {
    let opts = AcquireOptions::default();
    resolve_with(fx, src, scope, specs, opts, &FakeClock::default())
}

// ── On arrival ──────────────────────────────────────────────────────────────

/// An image copy blanks a file no held key opens, unit by unit, without a read of its own for
/// each unit: a side read per unit made such a copy take hours. A file a key opens still reads.
#[test]
fn a_file_no_held_key_opens_costs_an_image_copy_no_side_reads() {
    const UNITS: u32 = 64;
    let files = [stream(1, 10, Some(K1)), stream(2, UNITS, Some(K2))];
    let fx = fixture(&files, 2, &[&[0], &[1]]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let src = CountingSource::new(fx.source());
    let log = src.log();
    let mut w = set.whole_disc_reader(&fx.disc, src, None).unwrap();
    let before = log.count();
    for u in 0..UNITS {
        let mut buf = vec![0xAAu8; ALIGNED_UNIT_LEN];
        w.read_sectors(fx.unit(1, u), 3, &mut buf, true).unwrap();
        assert!(buf.iter().all(|&b| b == 0), "unit {u} is blanked");
    }
    assert_eq!(w.blanked_units(), u64::from(UNITS));
    let reads = log.count() - before;
    assert!(
        reads <= UNITS as usize + 4,
        "{reads} reads for {UNITS} units: the piece is proven again for each unit"
    );
    assert_eq!(
        read(&mut w, &fx, 0, 0, 10).unwrap(),
        fx.plain(fx.unit(0, 0), 10)
    );
}

// A source that is stopped after `left` more reads.
struct StoppedAfter {
    inner: Faulty,
    left: u32,
}

impl SectorSource for StoppedAfter {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        if self.left == 0 {
            return Err(Error::Halted);
        }
        self.left -= 1;
        self.inner.read_sectors(lba, count, buf, r)
    }
}

/// A Stop during a side read ends the read as a Stop; it is no evidence about the unit.
#[test]
fn a_stop_during_a_side_read_is_a_stop() {
    let (fx, set, src) = lazy_b(&[K1]);
    let stopped = StoppedAfter {
        inner: src,
        left: 1,
    };
    let mut r = set.title_reader(&fx.disc, 0, stopped).unwrap();
    let got = read(&mut r, &fx, 1, 4, 1);
    assert!(matches!(got, Err(Error::Halted)), "{:?}", got.err());
}

/// A sector beside the data that only hangs the drive is no partner; a drive that no longer
/// answers ends the read.
#[test]
fn a_side_read_that_hangs_the_drive_is_not_a_lost_drive() {
    use crate::udf::fixture::{AfterFault, BUS_FAULTS, FaultyDisc};
    for fault in BUS_FAULTS {
        let (fx, set, src) = lazy_b(&[K1, K2]);
        let beside = [fx.unit(1, 4), fx.unit(1, 6)];
        let hangs = FaultyDisc::new(src.clone(), &beside, fault, 0);
        let mut r = set.title_reader(&fx.disc, 0, hangs).unwrap();
        let got = read(&mut r, &fx, 1, 5, 1).expect("the unit asked for is readable");
        assert!(got == fx.plain(fx.unit(1, 5), 1));
        let proof = set.proof_cache().get(fx.file(1).0);
        assert_eq!(proof, Some(Proof::Provisional(1, fx.unit(1, 5))));

        let (fx, set, src) = lazy_b(&[K1, K2]);
        let dead = FaultyDisc::new(src, &beside, fault, 0).after(AfterFault::Dead);
        let mut r = set.title_reader(&fx.disc, 0, dead).unwrap();
        let got = read(&mut r, &fx, 1, 5, 1).map_err(|e| e.code());
        assert_eq!(got.err(), Some(fault().code()));
    }
}

/// The hang made the drive report a reset. The drive hands that on only where reads count on an
/// unlock or a session, which may be gone: the read beside the data must not swallow it.
#[test]
fn the_report_of_a_reset_after_a_side_read_ends_the_read() {
    use crate::udf::fixture::{AfterFault, BUS_FAULTS, FaultyDisc};
    for fault in BUS_FAULTS {
        let (fx, set, src) = lazy_b(&[K1, K2]);
        let beside = [fx.unit(1, 4), fx.unit(1, 6)];
        let reset = FaultyDisc::new(src, &beside, fault, 0).after(AfterFault::Reset);
        let mut r = set.title_reader(&fx.disc, 0, reset).unwrap();
        let got = read(&mut r, &fx, 1, 5, 1);
        assert!(got.is_err_and(|e| crate::scsi::reports_reset(&e)));
    }
}

// ── Several declared CPS units ──────────────────────────────────────────────

/// A damaged first unit (its flag and sync intact, opening under no key) does not refuse a disc
/// whose keys are held: the file's next units decide.
#[test]
fn a_damaged_first_unit_never_refuses_a_held_key() {
    let files = [stream(1, 10, Some(K1)), stream(2, 10, Some(K2))];
    let mut fx = fixture(&files, 2, &[&[0, 1]]);
    garble_keeping_sync(&mut fx, 1, 0);
    let calls = Calls::default();
    let set =
        resolve(&fx, titles(&[0]), &[Spec::keydb(&[K1, K2], &calls)]).expect("both keys are held");
    assert_eq!(set.status().keyed, 2);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 1, 9).unwrap(),
        fx.plain(fx.unit(1, 1), 9)
    );
}

/// Two units that open prove a key; one does not while the file has more. A first unit under
/// another held key does not key the file.
#[test]
fn one_unit_under_another_key_does_not_key_the_file() {
    let files = [stream(1, 10, Some(K1)), stream(2, 10, Some(K2))];
    let mut fx = fixture(&files, 2, &[&[0, 1]]);
    fx.reencrypt(1, 0, &K1);
    let calls = Calls::default();
    let set = resolve(&fx, titles(&[0]), &[Spec::keydb(&[K1, K2], &calls)]).unwrap();
    assert_eq!(set.status().keyed, 2);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 1, 9).unwrap(),
        fx.plain(fx.unit(1, 1), 9),
        "K2 keys the file"
    );
}

/// When only one of a file's units opens and no source has another key, the file is left to the
/// proof on arrival: neither keyed by that unit nor refused.
#[test]
fn a_file_with_one_opened_unit_is_left_to_arrival() {
    let files = [stream(1, 10, Some(K1)), stream(2, 10, Some(K3))];
    let mut fx = fixture(&files, 2, &[&[0], &[1]]);
    fx.reencrypt(1, 0, &K1);
    let calls = Calls::default();
    let set = resolve(&fx, titles(&[0, 1]), &[Spec::keydb(&[K1], &calls)]).unwrap();
    let (b, n) = fx.file(1);
    assert_eq!(set.status().keyed, 1);
    assert_eq!(set.lazy(), &[(b, b + n)]);
}

/// An empty answer is about the samples it was asked with: the next file is still asked for.
#[test]
fn an_empty_answer_for_one_file_still_asks_for_the_next() {
    let files = [
        stream(1, 10, Some(K1)),
        stream(2, 10, Some(K2)),
        stream(3, 10, Some(K3)),
    ];
    let fx = fixture(&files, 3, &[&[0], &[1], &[2]]);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls), Spec::online(&[K3], &calls)];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    assert_eq!(set.status().keyed, 2);
    assert_eq!(calls.of("online").len(), 2);
}

/// A source with no base key for the forensic clip is still asked for the forensic set.
#[test]
fn an_empty_base_answer_still_asks_for_the_forensic_set() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let mut online = fmts_online(&calls);
    online.keys = Vec::new();
    let specs = [Spec::keydb(&[K1], &calls), online];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).expect("the forensic set is asked for");
    assert_eq!(set.status().forensic, ForensicState::Resolved);
    let base = calls.of("online").iter().filter(|c| !c.forensic).count();
    assert_eq!(base, 1, "the clip's base units were asked with once");
}

/// A title-key file declaring no CPS unit does not leave the online source unasked.
#[test]
fn a_declared_count_of_zero_still_asks_the_online_source() {
    let fx = fixture(&[stream(1, 10, Some(K1))], 0, &[&[0]]);
    assert_eq!(fx.disc.declared_cps_units(), Some(0));
    let calls = Calls::default();
    let set = resolve(&fx, titles(&[0]), &[Spec::online(&[K1], &calls)])
        .expect("the online source holds the key");
    assert_eq!(set.status().keyed, 1);
}

/// KS-10: the files of one title share a key, so one empty answer covers them all. They do not
/// use up the requests left for a file of another CPS unit, with or without an unreadable file.
#[test]
fn files_one_empty_answer_covers_leave_requests_for_the_others() {
    let files = [
        stream(1, 10, Some(K2)),
        stream(2, 10, Some(K2)),
        stream(3, 10, Some(K3)),
        stream(4, 10, Some(K3)),
    ];
    let fx = fixture(&files, 2, &[&[0, 1], &[2], &[3]]);
    for (dead, keyed) in [(false, 2), (true, 1)] {
        let mut src = fx.source();
        if dead {
            let (d, n) = fx.file(3);
            src.kill(d, d + n);
        }
        let calls = Calls::default();
        let specs = [Spec::keydb(&[], &calls), Spec::online(&[K3], &calls)];
        let set = resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs)
            .unwrap_or_else(|e| panic!("dead={dead}: {e}"));
        assert_eq!(set.status().keyed, keyed, "dead={dead}");
        assert_eq!(calls.of("online").len(), 2, "dead={dead}");
    }
}

/// SG23 on the path a disc with an unreadable file takes: files of two titles never lend each
/// other units there either.
#[test]
fn an_unreadable_file_does_not_let_titles_lend_each_other_units() {
    let files = [
        stream(1, 4, Some(K2)),
        stream(2, 5, Some(K2)),
        stream(3, 10, Some(K1)),
    ];
    let fx = fixture(&files, 2, &[&[0], &[1], &[2]]);
    let mut src = fx.source();
    let (d, n) = fx.file(2);
    src.kill(d, d + n);
    let calls = Calls::default();
    let specs = [Spec::online(&[K2], &calls)];
    let r = resolve_from(&fx, &mut src, titles(&[0, 1, 2]), &specs);
    assert!(r.is_err(), "no key is held");
    assert_eq!(calls.len(), 0, "4 and 5 units are too few to ask with");
}

/// A whole-disc copy needs a file a held key opens, or may still open. A file in the clear is
/// not one: a copy whose encrypted files are all blank is refused, whatever the declared count.
#[test]
fn a_clear_file_does_not_make_an_unkeyed_copy_usable() {
    for parsed in [true, false] {
        let files = [stream(1, 10, Some(K2)), stream(2, 10, None)];
        let mut fx = fixture(&files, 2, &[&[0], &[1]]);
        if !parsed {
            fx.disc.aacs.as_mut().unwrap().uk_ro = vec![0u8; 8].into();
        }
        let calls = Calls::default();
        let r = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]);
        assert_eq!(code(r), E7032, "declared count parsed: {parsed}");
    }
}

/// A set acquired for another disc lends nothing: not its keys, not its Volume ID.
#[test]
fn a_seed_from_another_disc_is_not_used() {
    let mut other = two_units();
    other.disc.aacs.as_mut().unwrap().disc_hash = "0xffff".into();
    let calls = Calls::default();
    let seed = resolve(&other, titles(&[0]), &[Spec::keydb(&[K1], &calls)]).unwrap();
    let mut fx = two_units();
    fx.disc.aacs.as_mut().unwrap().volume_id = [0u8; 16];
    let calls = Calls::default();
    let opts = AcquireOptions {
        seed: Some(&seed),
        ..Default::default()
    };
    let r = resolve_with(
        &fx,
        &mut fx.source(),
        titles(&[0]),
        &[Spec::keydb(&[], &calls)],
        opts,
        &FakeClock::default(),
    );
    assert_eq!(code(r), E7022, "the other disc's key");
    assert_eq!(calls.of("keydb")[0].vid, None, "the other disc's VID");
}

// ── One declared CPS unit ───────────────────────────────────────────────────

/// A title in the clear needs no key, even when the disc's main title is encrypted and no
/// source has its key.
#[test]
fn a_clear_title_is_not_refused_for_the_main_titles_key() {
    let files = [stream(1, 20, Some(K1)), stream(2, 10, None)];
    let fx = fixture(&files, 1, &[&[0], &[1]]);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[], &calls)];
    let set = resolve(&fx, titles(&[1]), &specs).expect("title 1 is in the clear");
    assert_eq!((set.status().clear, set.status().keyed), (1, 0));
    assert_eq!(code(resolve(&fx, titles(&[0]), &specs)), E7022);
}

/// When read errors leave too little ciphertext to ask the online source with, the refusal
/// names the read error, not a missing key.
#[test]
fn a_disc_too_damaged_to_ask_with_is_a_read_error() {
    let fx = fixture(&[stream(1, 90, Some(K1))], 1, &[&[0]]);
    let mut src = fx.source();
    let (start, end) = (fx.unit(0, 6), fx.unit(0, 90));
    src.kill(start, end);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[], &calls), Spec::online(&[K1], &calls)];
    let r = resolve_from(&fx, &mut src, titles(&[0]), &specs);
    assert!(calls.of("online").is_empty(), "too few units to ask with");
    match r {
        Err(Error::DiscRead { sector, .. }) => {
            assert!((u64::from(start)..u64::from(end)).contains(&sector));
        }
        other => panic!("expected E6000, got {other:?}"),
    }
}

// ── HD DVD ──────────────────────────────────────────────────────────────────

// An HD DVD of one EVOB per `(TITLE_KEY_PTR, its Title Key, packs)`.
fn hddvd_fx(evobs: &[(u16, [u8; 16], usize)], titles: &[&[usize]]) -> Fx {
    let mut files: Vec<BdFile> = evobs
        .iter()
        .enumerate()
        .map(|(i, &(ptr, _, packs))| {
            BdFile::new(format!("HVDVD_TS/FEATURE{i}.EVO"), 0, None)
                .with_clip(ps_clip_keyed(packs, ptr))
        })
        .collect();
    files.push(BdFile::new("BDMV/index.bdmv", 1, None));
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]; 2], &[1]);
    let mut img = encrypted_bd_image(&files, &uk_ro);
    for (f, (_, key, _)) in evobs.iter().enumerate() {
        encrypt_ps(&mut img, f, key);
    }
    let disc = disc_over(&img, &uk_ro, titles, DiscFormat::HdDvd);
    Fx { img, disc }
}

// An online service that answers with its keys whatever the samples: the fake's match test
// knows BD units only.
fn hddvd_online(keys: &[[u8; 16]], calls: &Calls) -> Spec {
    Spec {
        answer: Answer::All,
        ..Spec::online(keys, calls)
    }
}

/// `[HD]` §4.3: a set that lacks a Title Key the content names is not final. The next source is
/// asked, and what the sources give is combined.
#[test]
fn hddvd_sources_complete_each_others_title_keys() {
    let fx = hddvd_fx(&[(1, K1, 60), (2, K2, 60)], &[&[0, 1]]);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls), hddvd_online(&[K2], &calls)];
    let set = resolve(&fx, titles(&[0]), &specs).expect("the two sources hold both keys");
    assert_eq!(calls.of("online").len(), 1);
    assert!(!set.status().best_effort);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    for f in [0, 1] {
        assert_eq!(
            read(&mut r, &fx, f, 0, 20).unwrap(),
            fx.plain(fx.file(f).0, 20),
            "file {f}"
        );
    }
}

/// A Title Key the content names and no source holds is a missing key (E7022), refused before
/// any output; a complete keydb asks nobody else.
#[test]
fn hddvd_a_title_key_no_source_holds_is_missing() {
    let fx = hddvd_fx(&[(1, K1, 60), (2, K2, 60)], &[&[0, 1]]);
    let calls = Calls::default();
    let r = resolve(&fx, titles(&[0]), &[Spec::keydb(&[K1], &calls)]);
    assert_eq!(code(r), E7022);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls), hddvd_online(&[], &calls)];
    resolve(&fx, titles(&[0]), &specs).expect("the keydb holds both");
    assert!(calls.of("online").is_empty());
}

/// The keys are proven on the title being ripped, not on the main title only.
#[test]
fn hddvd_keys_are_proven_on_the_titles_in_scope() {
    let fx = hddvd_fx(&[(1, K1, 90), (2, K2, 60)], &[&[0], &[1]]);
    let calls = Calls::default();
    let r = resolve(&fx, titles(&[1]), &[Spec::keydb(&[K1], &calls)]);
    assert_eq!(code(r), E7022, "title 1's key is not held");
    let r = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]);
    assert_eq!(code(r), E7032, "a whole-disc copy holds title 1 too");
    let set = resolve(&fx, titles(&[1]), &[Spec::keydb(&[K1, K2], &calls)]).unwrap();
    let mut r = set.title_reader(&fx.disc, 1, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 0, 20).unwrap(),
        fx.plain(fx.file(1).0, 20)
    );
}

/// The online service answers with one base key and no number of its own: the key belongs to the
/// Title Key number whose packs it opens.
#[test]
fn hddvd_a_single_key_is_numbered_by_the_packs_it_opens() {
    let fx = hddvd_fx(&[(2, K1, 60)], &[&[0]]);
    let calls = Calls::default();
    let set = resolve(&fx, titles(&[0]), &[hddvd_online(&[K1], &calls)])
        .expect("K1 opens the packs that name Title Key 2");
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 20).unwrap(),
        fx.plain(fx.file(0).0, 20)
    );
}

/// One bad sector in every proof window does not make the packs around it uncheckable: a wrong
/// key is still found out, and the next source asked.
#[test]
fn hddvd_a_bad_sector_does_not_let_a_wrong_key_pass() {
    let fx = hddvd_fx(&[(1, K1, 60)], &[&[0]]);
    let mut src = fx.source();
    let bad = fx.file(0).0 + 55;
    src.kill(bad, bad + 1);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[WRONG], &calls), hddvd_online(&[K1], &calls)];
    let set = resolve_from(&fx, &mut src, titles(&[0]), &specs).unwrap();
    assert_eq!(calls.of("online").len(), 1, "the wrong key was found out");
    assert!(!set.status().best_effort);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 0, 0, 20).unwrap(),
        fx.plain(fx.file(0).0, 20)
    );
}

/// With too few samples left in a damaged main title, the units found while probing the files
/// are sent: the online source is not asked with less than it accepts.
#[test]
fn hddvd_damaged_main_samples_are_topped_up_from_the_probes() {
    let fx = hddvd_fx(&[(1, K1, 270)], &[&[0]]);
    let mut src = fx.source();
    // One dead unit in each of the sampler's first five windows (see
    // `damaged_main_samples_still_reach_the_online_source_after_a_keydb_miss`).
    for u in [11, 26, 41, 56, 71] {
        let lba = fx.unit(0, u);
        src.kill(lba, lba + 3);
    }
    let calls = Calls::default();
    let specs = [Spec::keydb(&[], &calls), hddvd_online(&[K1], &calls)];
    resolve_from(&fx, &mut src, titles(&[0]), &specs).unwrap();
    let online = calls.of("online");
    assert_eq!(online.len(), 1);
    assert!(
        online[0].samples >= MIN_SAMPLE_UNITS,
        "{} samples",
        online[0].samples
    );
}

/// Packs on which no structural check applies prove nothing about a key: the first source's keys
/// are used as best effort, and the status says so.
#[test]
fn hddvd_packs_nothing_can_check_are_best_effort() {
    use crate::aacs::hddvd::tests::{cpi, nav_pack, video_pack};
    let clip: Vec<u8> = (0..60)
        .flat_map(|i| match i % 10 {
            0 => nav_pack(&cpi(1, i + 1)),
            _ => video_pack(i as u8),
        })
        .collect();
    let files = [
        BdFile::new("HVDVD_TS/FEATURE.EVO", 0, None).with_clip(clip),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let mut img = encrypted_bd_image(&files, &uk_ro);
    encrypt_ps(&mut img, 0, &K1);
    let disc = disc_over(&img, &uk_ro, &[&[0]], DiscFormat::HdDvd);
    let fx = Fx { img, disc };
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls), hddvd_online(&[K1], &calls)];
    let set = resolve(&fx, titles(&[0]), &specs).unwrap();
    assert_eq!((set.status().keyed, set.status().best_effort), (1, true));
    assert!(calls.of("online").is_empty());
}

// Record file `b`'s data as a second extent of file `a`, in `a`'s UDF File Entry.
fn append_extent(img: &mut EncryptedBdImage, a: usize, b: usize) {
    let (len_a, len_b) = (img.files[a].1 * 2048, img.files[b].1 * 2048);
    // A File Entry (tag 261) with one short allocation descriptor, `len` bytes long.
    let entry = |s: &[u8], len: u32| {
        s[..2] == 261u16.to_le_bytes()
            && s[172..176] == 8u32.to_le_bytes()
            && s[176..180] == len.to_le_bytes()
    };
    let second = img
        .image
        .chunks(2048)
        .find(|s| entry(s, len_b))
        .map(|s| s[176..184].to_vec())
        .expect("the second file's entry");
    let mut patched = 0;
    for s in img.image.chunks_mut(2048).filter(|s| entry(s, len_a)) {
        s[56..64].copy_from_slice(&u64::from(len_a + len_b).to_le_bytes());
        s[172..176].copy_from_slice(&16u32.to_le_bytes());
        s[184..192].copy_from_slice(&second);
        patched += 1;
    }
    assert!(patched > 0, "the first file's entry");
}

// An HD DVD whose feature, file 0 going on in file 1, is one EVO of two extents. The first ends
// in the middle of an EVOBU: packs 45..50 lie in the second, their NV_PCK in the first. File 2,
// an EVO with CPIs of its own, lies between the two, or after them when `adjacent`.
fn split_evo_fx(adjacent: bool) -> Fx {
    let mut first = ps_clip_keyed(81, 1);
    let second = first.split_off(45 * 2048);
    let part = if adjacent { "B_PART.BIN" } else { "D_PART.BIN" };
    let file = |name: &str, clip| BdFile::new(format!("HVDVD_TS/{name}"), 0, None).with_clip(clip);
    let files = [
        file("A_FEATURE.EVO", first),
        file(part, second),
        file("C_OTHER.EVO", ps_clip_keyed(30, 1)),
        BdFile::new("BDMV/index.bdmv", 1, None),
    ];
    let uk_ro = unit_key_ro(AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let mut img = encrypted_bd_image(&files, &uk_ro);
    let ((a, n), (b, m)) = (img.files[0], img.files[1]);
    let follows = if adjacent { b } else { img.files[2].0 };
    assert_eq!(a + n, follows, "the layout this fixture is about");
    encrypt_packs(&mut img, (a..a + n).chain(b..b + m), &K1);
    encrypt_ps(&mut img, 2, &K1);
    append_extent(&mut img, 0, 1);
    let disc = disc_over(&img, &uk_ro, &[&[0, 1], &[2]], DiscFormat::HdDvd);
    Fx { img, disc }
}

// Whether the `n` packs at `lba` come out of `r` as they are on the plain disc.
fn reads_plain<S: SectorSource>(r: &mut S, fx: &Fx, lba: u32, n: u32) -> bool {
    let mut buf = vec![0u8; n as usize * 2048];
    let got = r.read_sectors(lba, n as u16, &mut buf, false).unwrap();
    assert_eq!(got, buf.len());
    let at = lba as usize * 2048;
    buf[..] == fx.img.plain[at..at + buf.len()]
}

/// An image copy reads an EVO's second extent right after the file that lies before it on the
/// disc: its first packs open under the NV_PCK in the first extent, however the reads divide.
#[test]
fn hddvd_a_split_evo_opens_across_the_file_between_its_extents() {
    let fx = split_evo_fx(false);
    let specs = [Spec::keydb(&[K1], &Calls::default())];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    let (start, end) = (fx.file(0).0, fx.file(1).0 + fx.file(1).1);
    for batch in [end - start, 15, 7, 1] {
        let mut r = set
            .whole_disc_reader_keeping_names(&fx.disc, fx.source(), None)
            .unwrap();
        let mut at = start;
        while at < end {
            let n = batch.min(end - at);
            assert!(reads_plain(&mut r, &fx, at, n), "{n} packs at {at}");
            at += n;
        }
        assert_eq!(r.blanked_units(), 0, "batches of {batch}");
    }
}

/// A read that starts at the first sector of an EVO's second extent, or inside it, looks back
/// into the end of the first extent.
#[test]
fn hddvd_a_read_in_a_later_extent_looks_back_into_the_one_before() {
    let fx = split_evo_fx(false);
    let specs = [Spec::keydb(&[K1], &Calls::default())];
    let set = resolve(&fx, titles(&[0]), &specs).unwrap();
    for skip in [0, 2] {
        let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
        let at = fx.file(1).0 + skip;
        assert!(reads_plain(&mut r, &fx, at, 6), "{skip} packs in");
        assert_eq!(r.blanked_units(), 0);
    }
}

/// A title is read in file order, so what the last NV_PCK of one extent says is carried into the
/// next extent: no read is spent looking back.
#[test]
fn hddvd_a_title_read_carries_the_cpi_into_the_next_extent() {
    let fx = split_evo_fx(false);
    let specs = [Spec::keydb(&[K1], &Calls::default())];
    let set = resolve(&fx, titles(&[0]), &specs).unwrap();
    let src = CountingSource::new(fx.source());
    let log = src.log();
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    let (first, second) = (fx.file(0), fx.file(1));
    assert!(reads_plain(&mut r, &fx, first.0, first.1));
    assert!(reads_plain(&mut r, &fx, second.0, second.1));
    let asked = [(first.0, first.1 as u16), (second.0, second.1 as u16)];
    assert_eq!(log.reads(), asked);
}

/// An EVO recorded as several adjacent extents reads as one: no look-back at the seam.
#[test]
fn hddvd_adjacent_extents_cost_no_extra_read() {
    let fx = split_evo_fx(true);
    let specs = [Spec::keydb(&[K1], &Calls::default())];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    let src = CountingSource::new(fx.source());
    let log = src.log();
    let mut r = set
        .whole_disc_reader_keeping_names(&fx.disc, src, None)
        .unwrap();
    let start = fx.file(0).0;
    let asked: Vec<(u32, u16)> = (0..9).map(|i| (start + i * 9, 9)).collect();
    for &(lba, n) in &asked {
        assert!(reads_plain(&mut r, &fx, lba, u32::from(n)), "at {lba}");
    }
    assert_eq!(log.reads(), asked);
    assert_eq!(r.blanked_units(), 0);
}

// ── Evidence and the forensic layout ────────────────────────────────────────

/// A title rip keys its title extents when the filesystem cannot be read again, except on a disc
/// that can carry forensic segments: those would be decrypted with the base key.
#[test]
fn an_unreadable_filesystem_is_only_fatal_to_a_title_rip_of_an_fmts_disc() {
    for (format, refused) in [(DiscFormat::Fmts, true), (DiscFormat::BluRay, false)] {
        let mut fx = two_units();
        fx.disc.format = format;
        let mut src = fx.source();
        // The Anchor Volume Descriptor Pointer and its backups.
        let last = SectorSource::capacity_sectors(&src) - 1;
        for anchor in [256, last - 256, last] {
            src.kill(anchor, anchor + 1);
        }
        let ctx = crate::ctx::Ctx::default();
        let r = KeyEvidence::from_disc(&fx.disc, &mut src, titles(&[0]), &ctx);
        assert_eq!(r.is_err(), refused, "{format:?}: {:?}", r.err());
    }
}

/// A sector of the filesystem that only hangs the drive costs a title rip what it holds; a
/// drive that no longer answers ends the acquisition with its own error.
#[test]
fn a_hanging_filesystem_sector_does_not_end_a_title_rip() {
    use crate::udf::fixture::{AfterFault, BUS_FAULTS, FaultyDisc};
    let fx = two_units();
    let ctx = crate::ctx::Ctx::default();
    let mut src = CountingSource::new(fx.source());
    let log = src.log();
    KeyEvidence::from_disc(&fx.disc, &mut src, titles(&[0]), &ctx).unwrap();
    // Every sector asked for but the anchor (256), which tells a hanging sector from a dead bus.
    let reads = log.reads();
    let asked: std::collections::BTreeSet<u32> = reads
        .iter()
        .map(|r| r.0)
        .filter(|&lba| lba != 256)
        .collect();
    assert!(!asked.is_empty());
    for bad in asked {
        for fault in BUS_FAULTS {
            let mut src = FaultyDisc::new(fx.source(), &[bad], fault, 0);
            let ev = KeyEvidence::from_disc(&fx.disc, &mut src, titles(&[0]), &ctx);
            let ev = ev.unwrap_or_else(|e| panic!("sector {bad}: {e:?}"));
            assert!(!ev.pieces().is_empty(), "sector {bad}");

            let mut src = FaultyDisc::new(fx.source(), &[bad], fault, 0).after(AfterFault::Dead);
            let r = KeyEvidence::from_disc(&fx.disc, &mut src, titles(&[0]), &ctx);
            let code = r.map(|_| ()).map_err(|e| e.code());
            assert_eq!(code, Err(fault().code()), "sector {bad}");
        }
    }
}

/// A source that is gone while the forensic segments are read ends the acquisition; it is not
/// "forensic keys pending" or an unknown phase.
#[test]
fn a_source_gone_at_the_forensic_segments_ends_the_acquisition() {
    let fx = fmts_fixture();
    for (from, to) in [(0, 16), (20, 36)] {
        let mut src = fx.source();
        src.fatal = true;
        src.kill(fx.unit(1, from), fx.unit(1, to));
        let calls = Calls::default();
        let specs = [Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)];
        let r = resolve_from(&fx, &mut src, titles(&[2]), &specs);
        assert!(
            matches!(r, Err(Error::SourceTerminated)),
            "units {from}..{to}: {r:?}"
        );
    }
}

// `fmts_fixture` with its second segment's packet range set to `start..=end`.
fn fmts_second_segment(start: u32, end: u32) -> Fx {
    let mut fx = fmts_fixture();
    // An 8-byte header, a 16-byte record, then the second record's range at its byte 8.
    let at = fx.file(2).0 as usize * 2048 + 8 + 16 + 8;
    fx.img.image[at..at + 4].copy_from_slice(&start.to_be_bytes());
    fx.img.image[at + 4..at + 8].copy_from_slice(&end.to_be_bytes());
    fx
}

/// A segment need not start on a sector: one that starts inside a sector and ends in the next
/// covers both, and is no reason to refuse the disc.
#[test]
fn a_segment_starting_inside_a_sector_has_a_sector_range() {
    // Packets 645..=650: bytes 123840..124992, sectors 60 and 61 of the clip.
    let fx = fmts_second_segment(645, 650);
    let mut src = fx.source();
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let layout = crate::keys::fmts::layout(&fs, &mut src)
        .unwrap()
        .expect("FMTS");
    let c = fx.file(1).0;
    assert!(!layout.unresolved);
    assert_eq!(layout.ranges, [(c, c + 48, 1), (c + 60, c + 62, 2)]);
}

/// A segment that runs past the end of its clip has no sector range: the disc is refused (E7026),
/// the segment is never decrypted as base content.
#[test]
fn a_segment_past_the_clips_end_refuses() {
    let fx = fmts_second_segment(640, 1_000_000);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)];
    assert_eq!(code(resolve(&fx, titles(&[2]), &specs)), E7026);
}

/// A key service cannot flood the forensic set: keys past the last index the segment table names
/// are not kept.
#[test]
fn the_forensic_set_ends_at_the_last_index_the_table_names() {
    let fx = fmts_fixture();
    let calls = Calls::default();
    let mut online = fmts_online(&calls);
    online.fmts.extend((0..300u32).map(|i| {
        let mut k = [0u8; 16];
        k[..4].copy_from_slice(&(i + 1).to_be_bytes());
        k
    }));
    let specs = [Spec::keydb(&[K1], &calls), online];
    let set = resolve(&fx, titles(&[2]), &specs).unwrap();
    assert_eq!(set.status().forensic, ForensicState::Resolved);
    assert_eq!(set.0.fmts_keys, [F1, F2]);
}

// ── What a review of the above found ────────────────────────────────────────

/// A key under a number none of the packs read names was never checked: it does not stand in the
/// way of the next source's key for that number, and the content it would garble is decrypted.
#[test]
fn hddvd_an_unchecked_wrong_key_never_displaces_the_right_one() {
    // Title Key 1 is named only in the smallest file, past the last proof window.
    let mut evobs = vec![(2u16, K2, 60usize); 13];
    evobs.push((1, K1, 30));
    let lists: Vec<[usize; 1]> = (0..evobs.len()).map(|i| [i]).collect();
    let titles: Vec<&[usize]> = lists.iter().map(|t| &t[..]).collect();
    let fx = hddvd_fx(&evobs, &titles);
    let calls = Calls::default();
    let specs = [
        Spec::keydb(&[WRONG], &calls),
        hddvd_online(&[K1, K2], &calls),
    ];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).expect("the online source holds both");
    let mut r = set.title_reader(&fx.disc, 13, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 13, 0, 10).unwrap(),
        fx.plain(fx.file(13).0, 10)
    );
}

/// A short title beside the main one may hold too little ciphertext to ask with: the main
/// title's units are sent, as the source answers for the disc.
#[test]
fn hddvd_a_short_title_asks_with_the_main_titles_units() {
    let mut fx = hddvd_fx(&[(1, K1, 270), (2, K2, 15)], &[&[0], &[1]]);
    for t in &mut fx.disc.titles {
        t.content_format = ContentFormat::MpegPs;
    }
    let calls = Calls::default();
    resolve(&fx, titles(&[1]), &[hddvd_online(&[K1, K2], &calls)]).unwrap();
    let online = calls.of("online");
    assert_eq!(online.len(), 1);
    assert!(
        online[0].samples >= MIN_SAMPLE_UNITS,
        "{} samples",
        online[0].samples
    );
}

/// A file the held key opens in one unit, with one garbled and the rest unreadable, may still be
/// copied: the reader decides unit by unit.
#[test]
fn a_badly_damaged_copy_with_a_key_that_opens_is_not_refused() {
    let mut fx = fixture(&[stream(1, 10, Some(K1))], 1, &[&[0]]);
    garble_keeping_sync(&mut fx, 0, 1);
    let mut src = fx.source();
    src.kill(fx.unit(0, 2), fx.unit(0, 10));
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls)];
    resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs).expect("K1 opens a unit");
}

/// An answer that repeats a key already held is no answer for the file it was asked for: such a
/// source is not asked again for each file.
#[test]
fn a_source_repeating_a_held_key_is_not_asked_for_every_file() {
    let mut files = vec![stream(1, 10, Some(K1))];
    files.extend((2..8).map(|n| stream(n, 10, Some(K2))));
    let lists: Vec<[usize; 1]> = (0..files.len()).map(|i| [i]).collect();
    let titles: Vec<&[usize]> = lists.iter().map(|t| &t[..]).collect();
    for declared in [0, 7] {
        let fx = fixture(&files, declared, &titles);
        let calls = Calls::default();
        let online = Spec {
            answer: Answer::All,
            ..Spec::online(&[K1], &calls)
        };
        let set = resolve(&fx, KeyScope::WholeDisc, &[online]).expect("K1 opens a file");
        assert_eq!(set.status().keyed, 1, "{declared} declared");
        assert!(
            calls.len() <= 3,
            "{declared} declared: {} requests",
            calls.len()
        );
    }
}

/// A source without the forensic set is asked a few times for each phase, not once for every
/// segment that could anchor it.
#[test]
fn a_source_without_the_forensic_set_is_asked_a_few_times() {
    use crate::aacs::segment::Segment;
    const SEGMENTS: u32 = 16;
    const PACKETS: u32 = 16 * 32;
    let segments = (0..SEGMENTS)
        .map(|i| Segment {
            index: 1,
            start_spn: i * PACKETS,
            end_spn: (i + 1) * PACKETS - 1,
        })
        .collect();
    let sectors = SEGMENTS * 48;
    let layout = crate::keys::fmts::Layout {
        segments,
        clip: vec![Extent {
            start_lba: 0,
            sector_count: sectors,
        }],
        ranges: Vec::new(),
        unresolved: false,
    };
    let mut src = MemSource::new(vec![0u8; sectors as usize * 2048]);
    let mut asked = 0;
    let r = crate::keys::fmts::anchor(&mut src, &layout, None, &mut |_| {
        asked += 1;
        Ok(None)
    });
    assert!(matches!(r, Ok(crate::keys::fmts::Anchor::Missing(None))));
    assert_eq!(asked, 4, "two segments, both phases");
}

/// A drive lost while the main title is sampled is the drive's error, not a missing key.
#[test]
fn a_drive_lost_while_sampling_the_main_title_is_a_drive_error() {
    let fx = two_units();
    // The main title: of two titles this long, the last.
    let (start, sectors) = fx.file(1);
    // Single units still read: the bus dies at the first larger read, the main title's.
    let mut src = DeadBus {
        from: 4,
        ..DeadBus::drive(&fx, (start, start + sectors))
    };
    let calls = Calls::default();
    let r = resolve_from(&fx, &mut src, titles(&[0]), &[Spec::keydb(&[], &calls)]);
    assert!(matches!(r, Err(Error::IoError { .. })), "{r:?}");
}

/// One sector that hangs the drive is damage while the drive answers elsewhere: the forensic
/// anchor goes on with the next units.
#[test]
fn a_hanging_sector_in_a_forensic_segment_does_not_end_the_acquisition() {
    let fx = fmts_fixture();
    let bad = fx.unit(1, 0);
    let mut src = DeadBus {
        hangs: true,
        ..DeadBus::drive(&fx, (bad, bad + 1))
    };
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)];
    let set = resolve_from(&fx, &mut src, titles(&[2]), &specs).expect("one bad sector");
    assert_eq!(set.status().forensic, ForensicState::Resolved);
}

/// An image copy whose first unit of an unproven file opened under another file's key still
/// decrypts the units its own held key opens.
#[test]
fn an_image_tries_every_held_key_after_a_stray_first_unit() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| fx.reencrypt(1, 0, &K1));
    let (b, n) = fx.file(1);
    // No neighbour reads, so the stray unit proves K1 for now.
    src.kill(fx.unit(1, 1), b + n);
    let mut w = set.whole_disc_reader(&fx.disc, src.clone(), None).unwrap();
    read(&mut w, &fx, 1, 0, 1).unwrap();
    src.heal();
    assert_eq!(
        read(&mut w, &fx, 1, 1, 9).unwrap(),
        fx.plain(fx.unit(1, 1), 9)
    );
    assert_eq!(w.blanked_units(), 0);
}

// ── Blanked counts ──────────────────────────────────────────────────────────

// An HD DVD keyed under K1 whose NV_PCK at pack 10 is then lost: the CPI of pack 0 no
// longer opens the audio packs after it, and packs 11..=19 are blanked.
fn hddvd_lost_nav_fx() -> (Fx, KeyRing) {
    let mut fx = hddvd_fx(&[(1, K1, 60)], &[&[0]]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let at = (fx.file(0).0 as usize + 10) * 2048;
    fx.img.image[at..at + 2048].fill(0);
    (fx, set)
}

#[test]
fn hddvd_extract_counts_the_bytes_of_blanked_packs() {
    let (fx, set) = hddvd_lost_nav_fx();
    let mut src = fx.source();
    let dest = tempfile::tempdir().unwrap();
    let opts = crate::disc::ExtractOptions {
        keys: Some(&set),
        ..Default::default()
    };
    let res = fx
        .disc
        .extract_tree(&mut src, dest.path(), &opts, &crate::ctx::Ctx::default())
        .unwrap();
    let evo = res
        .files
        .iter()
        .find(|f| f.path.ends_with("FEATURE0.EVO"))
        .expect("the feature is extracted");
    assert_eq!(evo.bytes_unreadable, 9 * 2048);
}

#[test]
fn hddvd_mux_counts_the_bytes_of_blanked_packs() {
    use crate::pes::PesSource;
    let (fx, set) = hddvd_lost_nav_fx();
    let _serial = crate::sector::prefetched::holder_test_lock();
    let policy = crate::sector::read_stage::ReadPolicy::Image { batch: 30 };
    let mut stream = crate::mux::resolve::build_keyed_pipeline(
        fx.source(),
        fx.disc.titles[0].clone(),
        &set,
        policy,
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    while stream.read().expect("damage never fails the mux").is_some() {}
    assert_eq!(stream.lost_bytes(), 9 * 2048);
}

// Reads widen to whole units, so two of them can both cover one unit: it is lost once.
#[test]
fn a_unit_split_between_two_reads_is_counted_once_when_no_key_opens_it() {
    let files = [stream(1, 10, Some(K1)), stream(2, 64, Some(K2))];
    let fx = fixture(&files, 2, &[&[0], &[1]]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    let at = fx.unit(1, 0);
    for (lba, sectors) in [(at, 4u16), (at + 4, 5)] {
        let mut buf = vec![0xAAu8; usize::from(sectors) * 2048];
        w.read_sectors(lba, sectors, &mut buf, true).unwrap();
        assert!(buf.iter().all(|&b| b == 0), "the read at {lba} is blanked");
    }
    assert_eq!(w.blanked_units(), 3);
}
