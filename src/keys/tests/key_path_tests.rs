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
        holed: false,
    };
    let mut src = MemSource::new(vec![0xC0u8; sectors as usize * 2048]);
    let mut asked = 0;
    let r = crate::keys::fmts::anchor(&mut src, &layout, None, &mut |_| {
        asked += 1;
        Ok(None)
    });
    assert!(matches!(r, Ok(crate::keys::fmts::Anchor::Missing)));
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

// ── A stale CPI flag ────────────────────────────────────────────────────────

// Set the CPI flag of the first packet of units `0..10` of file `i`, which is clear TS.
fn flag_stale(fx: &mut Fx, i: usize) {
    for u in 0..10 {
        let at = fx.unit(i, u) as usize * 2048;
        fx.img.image[at] |= 0xC0;
    }
}

/// KS-5 [BD] §3.10.2: CPI "shall be set to 00₂ if the data is not encrypted", so clear TS
/// under a set flag is a stale flag: no source is asked and nothing is blanked.
#[test]
fn clear_ts_with_stale_flags_is_resolved_clear() {
    for declared in [1, 2] {
        let mut fx = fixture(&[stream(1, 10, None)], declared, &[&[0]]);
        flag_stale(&mut fx, 0);
        for keys in [&[][..], &[K1][..]] {
            for scope in [titles(&[0]), KeyScope::WholeDisc] {
                let calls = Calls::default();
                let set = resolve(&fx, scope, &[Spec::keydb(keys, &calls)]).expect("clear TS");
                assert_eq!(calls.len(), 0, "declared {declared}");
                assert_eq!(set.status().clear, 1, "declared {declared}");
                let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
                assert_eq!(
                    read(&mut r, &fx, 0, 0, 10).unwrap(),
                    fx.plain(fx.unit(0, 0), 10)
                );
                assert_eq!(r.blanked_units(), 0);
            }
        }
    }
}

#[test]
fn a_stale_flag_in_a_clear_piece_is_kept() {
    let mut fx = fixture(&[stream(1, 10, None)], 1, &[&[0]]);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[], &calls)]).unwrap();
    let at = fx.unit(0, 4) as usize * 2048;
    fx.img.image[at] |= 0xC0;
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    assert_eq!(
        read(&mut w, &fx, 0, 3, 3).unwrap(),
        fx.plain(fx.unit(0, 3), 3)
    );
    assert_eq!(w.blanked_units(), 0);
}

/// A clear unit under a stale flag is neither proof for a key nor evidence against one.
#[test]
fn a_stale_flag_is_no_evidence_for_a_key() {
    let (fx, set, src) = lazy_b_damaged(&[K1], |fx| {
        let at = fx.unit(1, 5) as usize * 2048;
        let plain = fx.img.plain[at..at + ALIGNED_UNIT_LEN].to_vec();
        fx.img.image[at..at + ALIGNED_UNIT_LEN].copy_from_slice(&plain);
        fx.img.image[at] |= 0xC0;
    });
    let b = fx.file(1).0;
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 5, 1).expect("clear TS needs no key"),
        fx.plain(fx.unit(1, 5), 1)
    );
    assert_eq!(set.proof_cache().get(b), None);
    assert_eq!(code(read(&mut r, &fx, 1, 6, 1)), E7022);
}

/// One declared unit keys every file unprobed, a clear one under stale flags included: the
/// key map must not decrypt it.
#[test]
fn a_stale_flag_in_a_keyed_piece_is_not_decrypted() {
    let files = [stream(1, 10, Some(K1)), stream(2, 10, None)];
    let mut fx = fixture(&files, 1, &[&[0, 1]]);
    flag_stale(&mut fx, 1);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[K1], &calls)]).unwrap();
    assert_eq!(set.status().keyed, 2);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(
        read(&mut r, &fx, 1, 0, 10).unwrap(),
        fx.plain(fx.unit(1, 0), 10)
    );
    assert_eq!(r.blanked_units(), 0);
}

// ── Damage on a clear disc ──────────────────────────────────────────────────

// Two clear files in one title.
fn clear_pair(declared: usize) -> Fx {
    let files = [stream(1, 10, None), stream(2, 10, None)];
    fixture(&files, declared, &[&[0, 1]])
}

#[test]
fn one_bad_sector_does_not_refuse_a_clear_disc() {
    for declared in [1, 2] {
        for scope in [titles(&[0]), KeyScope::WholeDisc] {
            let fx = clear_pair(declared);
            let src = fx.source();
            src.kill(fx.unit(0, 3), fx.unit(0, 3) + 1);
            let calls = Calls::default();
            let specs = [Spec::keydb(&[], &calls)];
            let set = resolve_from(&fx, &mut src.clone(), scope, &specs).expect("clear disc");
            assert_eq!(set.status().lazy, 1, "declared {declared}");
            let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
            assert_eq!(
                read(&mut r, &fx, 0, 0, 3).unwrap(),
                fx.plain(fx.unit(0, 0), 3)
            );
            assert_eq!(
                read(&mut r, &fx, 1, 0, 10).unwrap(),
                fx.plain(fx.unit(1, 0), 10)
            );
        }
    }
}

/// A damaged seed (KS-4) on a clear disc is damage, not ciphertext: the disc resolves, and a
/// title rip and an image copy both blank the unit, with or without a key.
#[test]
fn a_damaged_seed_does_not_refuse_a_clear_disc() {
    for declared in [1, 2] {
        for keys in [&[][..], &[K1][..]] {
            let mut fx = clear_pair(declared);
            damage_seed(&mut fx, 0, 3);
            let mut want = fx.plain(fx.unit(0, 0), 10);
            want[3 * ALIGNED_UNIT_LEN..4 * ALIGNED_UNIT_LEN].fill(0);
            let calls = Calls::default();
            let specs = [Spec::keydb(keys, &calls)];

            let set = resolve(&fx, KeyScope::WholeDisc, &specs).expect("clear disc");
            let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
            assert_eq!(read(&mut w, &fx, 0, 0, 10).unwrap(), want);
            assert_eq!(w.blanked_units(), 1);

            let set = resolve(&fx, titles(&[0]), &specs).expect("clear disc");
            let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
            assert_eq!(read(&mut r, &fx, 0, 0, 10).unwrap(), want);
            assert_eq!(r.blanked_units(), 1);
        }
    }
}

#[test]
fn one_bad_sector_does_not_probe_every_file_again() {
    let files: Vec<BdFile> = (1..=12)
        .map(|n| stream(n, 40, Some(K1)))
        .chain(std::iter::once(stream(13, 10, None)))
        .collect();
    let own: Vec<[usize; 1]> = (0..13).map(|i| [i]).collect();
    let own: Vec<&[usize]> = own.iter().map(|t| &t[..]).collect();
    let fx = fixture(&files, 2, &own);
    let src = fx.source();
    src.kill(fx.unit(12, 3), fx.unit(12, 3) + 1);
    let mut src = CountingSource::new(src);
    let log = src.log();
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1], &calls)];
    let set = resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs).unwrap();
    assert_eq!(set.status().keyed, 12);
    assert!(log.count() < 120, "{} reads", log.count());
}

// ── What a source is asked ──────────────────────────────────────────────────

/// A clear clip holding one unit no key opens is damage: its title is not refused.
#[test]
fn a_clear_clip_with_one_unopenable_unit_is_left_to_arrival() {
    let files = [stream(1, 10, Some(K1)), stream(2, 10, None)];
    let mut fx = fixture(&files, 2, &[&[0, 1]]);
    fx.reencrypt(1, 4, &WRONG);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls)];
    let set = resolve(&fx, titles(&[0]), &specs).expect("damage is not a missing key");
    let (b, n) = fx.file(1);
    assert_eq!(set.lazy(), [(b, b + n)]);
    let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
    let mut want = fx.plain(fx.unit(1, 3), 3);
    want[ALIGNED_UNIT_LEN..2 * ALIGNED_UNIT_LEN].fill(0);
    assert_eq!(read(&mut r, &fx, 1, 3, 3).unwrap(), want);
    assert_eq!(r.blanked_units(), 1);
}

#[test]
fn an_answer_reads_no_more_of_each_file_than_proves_it() {
    let files: Vec<BdFile> = std::iter::once(stream(1, 20, Some(K1)))
        .chain((2..=7).map(|n| stream(n, 10, Some(K2))))
        .collect();
    let own: Vec<[usize; 1]> = (0..7).map(|i| [i]).collect();
    let own: Vec<&[usize]> = own.iter().map(|t| &t[..]).collect();
    let fx = fixture(&files, 2, &own);
    let mut src = CountingSource::new(fx.source());
    let log = src.log();
    let calls = Calls::default();
    let specs = [Spec::online(&[K1, K2], &calls)];
    let set = resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs).unwrap();
    assert_eq!(set.status().keyed, 7);
    assert_eq!(calls.of("online").len(), 2);
    // Probe reads are one unit long.
    let probes: Vec<usize> = (1..7)
        .map(|i| {
            let (b, n) = fx.file(i);
            let inside = |&&(lba, len): &&(u32, u16)| len == 3 && lba >= b && lba < b + n;
            log.reads().iter().filter(inside).count()
        })
        .collect();
    let more = probes.iter().filter(|&&p| p > 2).count();
    assert_eq!(more, 1, "only the file asked with reads on: {probes:?}");
}

/// The main title may be the forensic clip while another title is ripped: its segment units
/// are still no sample for the unit key.
#[test]
fn main_samples_skip_forensic_units_when_the_clip_is_out_of_scope() {
    let mut fx = fmts_fixture_keyed(Some(K2), 1);
    fx.disc.titles.truncate(2);
    let calls = Calls::default();
    let set = resolve(&fx, titles(&[0]), &[fmts_online(&calls)]).expect("K2 opens the base");
    assert_eq!(set.status().keyed, 1);
    let first = &calls.of("online")[0];
    assert!(first.units.iter().all(|u| opens(u, &K2)));
}

/// An image copy that filled a hole left zero anchor batches: they are not asked with, so
/// they use up no request.
#[test]
fn blank_segments_do_not_use_up_the_anchor_requests() {
    use crate::aacs::segment::Segment;
    const PACKETS: u32 = 16 * 32;
    let segments = (0..3)
        .map(|i| Segment {
            index: 1,
            start_spn: i * PACKETS,
            end_spn: (i + 1) * PACKETS - 1,
        })
        .collect();
    let sectors = 3 * 48u32;
    let layout = crate::keys::fmts::Layout {
        segments,
        clip: vec![Extent {
            start_lba: 0,
            sector_count: sectors,
        }],
        ranges: Vec::new(),
        unresolved: false,
        holed: false,
    };
    let mut image = vec![0u8; sectors as usize * 2048];
    for unit in image[96 * 2048..].chunks_mut(ALIGNED_UNIT_LEN) {
        unit.fill(0xC0);
        unit[4] = 0x47;
    }
    let mut src = MemSource::new(image);
    let r = crate::keys::fmts::anchor(&mut src, &layout, None, &mut |b| {
        Ok((b[0][0] & 0xC0 != 0).then(|| vec![F1]))
    });
    assert!(matches!(r, Ok(crate::keys::fmts::Anchor::Keys(ref k)) if *k == [F1]));
}

// ── HD DVD and keyless copies ───────────────────────────────────────────────

/// An HD DVD has no proof on arrival: a scrambled pack no key covers fails E7013, on a set
/// resolved clear and on a keyless one alike.
#[test]
fn an_hd_dvd_never_blanks_packs_it_has_no_key_for() {
    for scope in [titles(&[0]), KeyScope::WholeDisc] {
        let mut fx = media_fx(Media::HdDvd, None, 1);
        let calls = Calls::default();
        let set = resolve(&fx, scope.clone(), &[Spec::keydb(&[], &calls)]).unwrap();
        encrypt_ps(&mut fx.img, 0, &K1);
        let got = if scope == KeyScope::WholeDisc {
            let mut r = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
            read(&mut r, &fx, 0, 0, 1)
        } else {
            let mut r = set.title_reader(&fx.disc, 0, fx.source()).unwrap();
            read(&mut r, &fx, 0, 0, 1)
        };
        assert_eq!(code(got), E7013, "{scope:?}");
    }
    let fx = media_fx(Media::HdDvd, Some(K1), 1);
    let none = KeyRing::none();
    let mut r = none.title_reader(&fx.disc, 0, fx.source()).unwrap();
    assert_eq!(code(read(&mut r, &fx, 0, 0, 1)), E7013);
}

/// KS-1 [BD] §3.10.1: "encryption is applied to every Aligned Unit in the file", so a file
/// the list cannot give has no known unit grid: a keyless copy fails with the read error.
#[test]
fn a_keyless_copy_never_skips_a_file_it_could_not_list() {
    let fx = two_units();
    let mut src = fx.source();
    let fs = crate::udf::read_filesystem(&mut src).unwrap();
    let dir = fs.find_dir("/BDMV/STREAM").unwrap();
    let entry = dir
        .entries
        .iter()
        .find(|e| e.name.eq_ignore_ascii_case("00002.m2ts"))
        .unwrap();
    let at = fs.metadata_start() + entry.meta_lba;
    src.kill(at, at + 1);
    let none = KeyRing::none();
    let got = code(none.whole_disc_reader_keeping_names(&fx.disc, src.clone(), None));
    assert!(got != E7022 && got != E7032, "the read error, not {got}");
    assert!(none.title_reader(&fx.disc, 0, src).is_ok());
}

/// The unit that proved a key provisionally is a partner that opened, for the damage after
/// it in the same read too.
#[test]
fn a_provisional_key_vouches_for_damage_in_its_own_batch() {
    let (fx, set, src) = lazy_b_damaged(&[K1, K2], |fx| {
        garble_keeping_sync(fx, 1, 6);
        garble_keeping_sync(fx, 1, 7);
    });
    let (b, n) = fx.file(1);
    src.kill(b, fx.unit(1, 5));
    src.kill(fx.unit(1, 8), b + n);
    let mut r = set.title_reader(&fx.disc, 0, src).unwrap();
    let mut want = fx.plain(fx.unit(1, 5), 3);
    want[ALIGNED_UNIT_LEN..].fill(0);
    assert_eq!(read(&mut r, &fx, 1, 5, 3).expect("damage, not E7022"), want);
    assert_eq!(r.blanked_units(), 2);
}

// ── Refusals that must stay ─────────────────────────────────────────────────

#[test]
fn a_keyless_disc_with_ciphertext_beside_damage_still_refuses() {
    let files = [stream(1, 10, None), stream(2, 10, Some(K2))];
    let fx = fixture(&files, 2, &[&[0, 1]]);
    for (scope, want) in [(titles(&[0]), E7022), (KeyScope::WholeDisc, E7032)] {
        let mut src = fx.source();
        src.kill(fx.unit(0, 3), fx.unit(0, 3) + 1);
        let calls = Calls::default();
        let r = resolve_from(&fx, &mut src, scope, &[Spec::keydb(&[], &calls)]);
        assert_eq!(code(r), want);
    }
}

/// Base content that reads clear does not excuse a missing base key when the forensic
/// segments are encrypted: the disc is refused before any output.
#[test]
fn a_clear_fmts_disc_with_encrypted_segments_and_a_bad_sector_is_still_refused() {
    let mut fx = fmts_fixture_keyed(None, 2);
    // The forensic clip's units outside its two segments, in the clear.
    for u in (16..20).chain(36..60) {
        let at = fx.unit(1, u) as usize * 2048;
        let plain = masked(&fx.img.plain[at..at + ALIGNED_UNIT_LEN]);
        fx.img.image[at..at + ALIGNED_UNIT_LEN].copy_from_slice(&plain);
    }
    let mut src = fx.source();
    src.kill(fx.unit(0, 3), fx.unit(0, 3) + 1);
    let calls = Calls::default();
    let mut keydb = Spec::keydb(&[], &calls);
    keydb.fmts = vec![F1, F2];
    let r = resolve_from(&fx, &mut src, KeyScope::WholeDisc, &[keydb]);
    assert_eq!(code(r), E7032);
}

#[test]
fn a_small_encrypted_file_with_no_key_still_refuses_up_front() {
    let files = [stream(1, 10, Some(K1)), stream(2, 6, Some(K2))];
    let fx = fixture(&files, 2, &[&[0, 1]]);
    let calls = Calls::default();
    let r = resolve(&fx, titles(&[0]), &[Spec::keydb(&[K1], &calls)]);
    assert_eq!(code(r), E7022);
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

// ── Too little to ask with ──────────────────────────────────────────────────

/// HD DVD: a sample-dependent source is not asked with fewer units than it accepts, and what
/// is refused for want of readable ones is a read error, not a missing key.
#[test]
fn hddvd_too_damaged_to_ask_with_is_a_read_error() {
    let fx = hddvd_fx(&[(1, K1, 60)], &[&[0]]);
    let mut src = fx.source();
    let (start, end) = (fx.unit(0, 4), fx.unit(0, 20));
    src.kill(start, end);
    let calls = Calls::default();
    let specs = [Spec::keydb(&[], &calls), hddvd_online(&[], &calls)];
    let r = resolve_from(&fx, &mut src, titles(&[0]), &specs);
    assert!(calls.of("online").is_empty(), "too few units to ask with");
    match r {
        Err(Error::DiscRead { sector, .. }) => {
            assert!((u64::from(start)..u64::from(end)).contains(&sector));
        }
        other => panic!("expected E6000, got {other:?}"),
    }
}

/// HD DVD probes only until one request's samples are held.
#[test]
fn hddvd_probing_stops_once_it_can_ask() {
    let fx = hddvd_fx(&[(1, K1, 270), (2, K2, 270)], &[&[0], &[1]]);
    let mut src = CountingSource::new(fx.source());
    let log = src.log();
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls)];
    resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs).unwrap();
    let inside = |&&(lba, len): &&(u32, u16)| {
        len == 3
            && (0..2).any(|f| {
                let (b, n) = fx.file(f);
                lba >= b && lba < b + n
            })
    };
    let probes = log.reads().iter().filter(inside).count();
    assert!(probes <= 12, "{probes} probe reads");
}

// ── A hole or a short tail under a stale flag ───────────────────────────────

#[test]
fn a_hole_in_a_stale_flagged_clear_unit_keeps_its_good_sectors() {
    let mut fx = fixture(&[stream(1, 10, None)], 1, &[&[0]]);
    flag_stale(&mut fx, 0);
    let calls = Calls::default();
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[], &calls)]).unwrap();
    let at = (fx.unit(0, 4) as usize + 1) * 2048;
    fx.img.image[at..at + 2048].fill(0);
    let mut want = fx.plain(fx.unit(0, 4), 1);
    want[2048..4096].fill(0);
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    assert_eq!(read(&mut w, &fx, 0, 4, 1).unwrap(), want);
    assert_eq!(w.blanked_units(), 0);
}

// Unit 9 of file 0 ends after six packets, zero-padded, under a stale flag.
fn short_tail(fx: &mut Fx) {
    let at = fx.unit(0, 9) as usize * 2048;
    fx.img.image[at + 6 * 192..at + ALIGNED_UNIT_LEN].fill(0);
    fx.img.image[at] |= 0xC0;
}

#[test]
fn a_short_stale_flagged_tail_is_clear() {
    let mut fx = fixture(&[stream(1, 10, None)], 1, &[&[0]]);
    short_tail(&mut fx);
    let calls = Calls::default();
    let set = resolve(&fx, titles(&[0]), &[Spec::keydb(&[], &calls)]).expect("clear TS");
    assert_eq!(set.status().clear, 1);

    let mut fx = fixture(&[stream(1, 10, None)], 1, &[&[0]]);
    let set = resolve(&fx, KeyScope::WholeDisc, &[Spec::keydb(&[], &calls)]).unwrap();
    short_tail(&mut fx);
    let mut want = fx.plain(fx.unit(0, 9), 1);
    want[6 * 192..].fill(0);
    let mut w = set.whole_disc_reader(&fx.disc, fx.source(), None).unwrap();
    assert_eq!(read(&mut w, &fx, 0, 9, 1).unwrap(), want);
    assert_eq!(w.blanked_units(), 0);
}

// ── Thin anchor batches ─────────────────────────────────────────────────────

// `n` index-1 segments of 16 units each, back to back from LBA 0.
fn anchor_layout(n: u32) -> crate::keys::fmts::Layout {
    const PACKETS: u32 = 16 * 32;
    let segments = (0..n)
        .map(|i| crate::aacs::segment::Segment {
            index: 1,
            start_spn: i * PACKETS,
            end_spn: (i + 1) * PACKETS - 1,
        })
        .collect();
    crate::keys::fmts::Layout {
        segments,
        clip: vec![Extent {
            start_lba: 0,
            sector_count: n * 48,
        }],
        ranges: Vec::new(),
        unresolved: false,
        holed: false,
    }
}

// Three segments' worth of zeros but for the flagged `units`, each filled with its byte.
fn anchor_image(units: &[(usize, u8)]) -> MemSource {
    let mut image = vec![0u8; 3 * 48 * 2048];
    for &(u, fill) in units {
        let unit = &mut image[u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN];
        unit.fill(fill);
        unit[4] = 0x47;
    }
    MemSource::new(image)
}

/// A batch that is mostly a filled hole is asked with only after the whole ones, so it uses up
/// no request a whole one needs.
#[test]
fn a_thin_anchor_batch_does_not_use_up_the_requests() {
    use crate::keys::fmts::{Anchor, anchor};
    let mut units: Vec<(usize, u8)> = [0, 1, 16, 17].map(|u| (u, 0xC0)).to_vec();
    units.extend((32..48).map(|u| (u, 0xC0)));
    let r = anchor(
        &mut anchor_image(&units),
        &anchor_layout(3),
        None,
        &mut |b| Ok(b.iter().all(|u| u[0] & 0xC0 != 0).then(|| vec![F1])),
    );
    assert!(matches!(r, Ok(Anchor::Keys(ref k)) if *k == [F1]));

    // With no whole batch the thin ones are still asked with.
    let r = anchor(
        &mut anchor_image(&units),
        &anchor_layout(2),
        None,
        &mut |_| Ok(Some(vec![F1])),
    );
    assert!(matches!(r, Ok(Anchor::Keys(ref k)) if *k == [F1]));
}

// ── Refusals and what they say ──────────────────────────────────────────────

// File 0 under K1 and file 1 under K2, one title each, file 1 unreadable.
fn dead_second_file() -> (Fx, Faulty) {
    let files = [stream(1, 20, Some(K1)), stream(2, 10, Some(K2))];
    let fx = fixture(&files, 2, &[&[0], &[1]]);
    let src = fx.source();
    let (d, n) = fx.file(1);
    src.kill(d, d + n);
    (fx, src)
}

/// Keys that open none of the files that could be read do not refuse the copy, as the unread
/// one may open, but the loss is reported as an error.
#[test]
fn wrong_keys_beside_an_unread_clip_are_reported() {
    let (fx, mut src) = dead_second_file();
    let calls = Calls::default();
    let specs = [Spec::keydb(&[WRONG], &calls)];
    let (r, events) =
        crate::testlog::capture(|| resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs));
    r.expect("the unread file may still open");
    let said = events.iter().filter(|e| {
        e.target == "freemkv::keys"
            && e.level == tracing::Level::ERROR
            && e.field("code") == Some("7032")
    });
    assert_eq!(said.count(), 1);
}

#[test]
fn a_clear_disc_with_an_unread_file_says_so() {
    let files = [stream(1, 10, None), stream(2, 10, Some(K2))];
    let fx = fixture(&files, 2, &[&[0], &[1]]);
    let mut src = fx.source();
    let (d, n) = fx.file(1);
    src.kill(d, d + n);
    let calls = Calls::default();
    let mut keydb = Spec::keydb(&[], &calls);
    keydb.fails = Some(|| Error::KeydbLoad { path: "k".into() });
    let (r, events) =
        crate::testlog::capture(|| resolve_from(&fx, &mut src, KeyScope::WholeDisc, &[keydb]));
    r.expect("what could be read is clear");
    let code = Error::KeydbLoad { path: "k".into() }.code().to_string();
    let said = events.iter().any(|e| {
        e.target == "freemkv::keys"
            && e.level == tracing::Level::WARN
            && e.field("code") == Some(code.as_str())
            && e.field("lba")
                .and_then(|l| l.parse::<u32>().ok())
                .is_some_and(|l| (d..d + n).contains(&l))
    });
    assert!(said, "{events:?}");
}
/// Every thin batch a phase has room for is asked with, not only the best one.
#[test]
fn a_second_thin_anchor_batch_is_asked_with_too() {
    use crate::keys::fmts::{Anchor, anchor};
    let r = anchor(
        &mut anchor_image(&[(0, 0xC0), (1, 0xC0), (16, 0xC1), (17, 0xC1)]),
        &anchor_layout(2),
        None,
        &mut |b| Ok(b.iter().any(|u| u[0] == 0xC1).then(|| vec![F1])),
    );
    assert!(matches!(r, Ok(Anchor::Keys(ref k)) if *k == [F1]));
}

#[test]
fn a_key_for_the_unread_file_alone_keeps_the_copy() {
    let (fx, mut src) = dead_second_file();
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K2], &calls)];
    let set = resolve_from(&fx, &mut src, KeyScope::WholeDisc, &specs).expect("K2 opens file 1");
    src.heal();
    let mut w = set.whole_disc_reader(&fx.disc, src, None).unwrap();
    assert_eq!(
        read(&mut w, &fx, 1, 0, 10).unwrap(),
        fx.plain(fx.unit(1, 0), 10)
    );
}

// ── A wrong segment key, read unit by unit ──────────────────────────────────

/// A live read narrows to single units, where a key that does not verify cannot be told from
/// damage: each unit is blanked and counted, and the title still reads to its end.
#[test]
fn a_wrong_segment_key_is_blanked_and_counted_unit_by_unit() {
    let mut fx = fmts_fixture();
    let calls = Calls::default();
    let specs = [Spec::keydb(&[K1, K2], &calls), fmts_online(&calls)];
    let set = resolve(&fx, KeyScope::WholeDisc, &specs).unwrap();
    for u in (0..16).step_by(2) {
        fx.reencrypt(1, u, &WRONG);
    }
    let mut r = set.title_reader(&fx.disc, 1, fx.source()).unwrap();
    for u in 0..16 {
        read(&mut r, &fx, 1, u, 1).unwrap_or_else(|e| panic!("unit {u}: {e}"));
    }
    assert_eq!(r.blanked_units(), 8);
}

/// The file list a keyless title rip reads for its unit grid, likewise: a sector that only
/// hangs the drive leaves the title on its extents, a dead drive ends it.
#[test]
fn a_hanging_filesystem_sector_keeps_a_keyless_title_on_its_extents() {
    use crate::udf::fixture::{AfterFault, BUS_FAULTS, FaultyDisc};
    let fx = two_units();
    let grid = |src: &mut dyn SectorSource| {
        let set = KeyRing::keyless_for_disc(&fx.disc, 0).expect("title 0");
        set.on_file_grid(&fx.disc.titles[0], src, &Halt::new())
            .map(|_| ())
            .map_err(|e| e.code())
    };
    let mut src = CountingSource::new(fx.source());
    let log = src.log();
    grid(&mut src).unwrap();
    // Every sector asked for but the anchor (256), which tells a hanging sector from a dead bus.
    let asked: std::collections::BTreeSet<u32> = log
        .reads()
        .iter()
        .map(|r| r.0)
        .filter(|&lba| lba != 256)
        .collect();
    assert!(!asked.is_empty());
    for bad in asked {
        for fault in BUS_FAULTS {
            let mut src = FaultyDisc::new(fx.source(), &[bad], fault, 0);
            assert_eq!(grid(&mut src), Ok(()), "sector {bad}");

            let mut src = FaultyDisc::new(fx.source(), &[bad], fault, 0).after(AfterFault::Dead);
            assert_eq!(grid(&mut src), Err(fault().code()), "sector {bad}");
        }
    }
}

// No source and no key: the refusal is certain at the first encrypted unit.
#[test]
fn a_disc_with_no_source_is_refused_without_probing_every_file() {
    let files: Vec<BdFile> = (1..=20).map(|n| stream(n, 60, Some(K1))).collect();
    let own: Vec<[usize; 1]> = (0..20).map(|i| [i]).collect();
    let own: Vec<&[usize]> = own.iter().map(|t| &t[..]).collect();
    for declared in [1, 2] {
        let fx = fixture(&files, declared, &own);
        let mut src = CountingSource::new(fx.source());
        let log = src.log();
        let r = resolve_from(&fx, &mut src, KeyScope::WholeDisc, &[]);
        assert_eq!(code(r), E7032, "declared {declared}");
        assert!(log.count() < 200, "{} reads", log.count());
    }
}
