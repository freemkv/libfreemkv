use super::*;
use crate::error::Result;
use crate::test_util::parts;

// How a whole crack scan of a source of this crate ends.
fn crack_key_outcome(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&Halt>,
) -> CrackOutcome {
    crack_key_scan(reader, extents, batch_sectors, halt, MAX_TRIES).outcome
}

/// Every sector is `fill`, but for the one at `crackable.0`.
struct MockSource {
    reads: std::cell::RefCell<Vec<u32>>,
    fill: Vec<u8>,
    /// Every read fails with CSS-locked sense `05/6F/03` (drive refusing
    /// scrambled reads because the bus-auth gate isn't open).
    lock_all: bool,
    crackable: Option<(u32, Vec<u8>)>,
}

impl MockSource {
    fn new(flag_byte: u8) -> Self {
        Self::of(flag_byte, 0xE0)
    }

    // `stream_id` 0xBF models a nav pack, which CSS never scrambles.
    fn of(flag_byte: u8, stream_id: u8) -> Self {
        let mut fill = vec![0; 2048];
        fill[0x14] = flag_byte;
        dvd_pack_header(&mut fill, stream_id);
        Self {
            reads: std::cell::RefCell::new(Vec::new()),
            fill,
            lock_all: false,
            crackable: None,
        }
    }
}

impl SectorSource for MockSource {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        self.reads.borrow_mut().push(lba);
        if self.lock_all {
            return Err(Error::DiscRead {
                sector: lba as u64,
                status: Some(2),
                sense: Some(crate::scsi::ScsiSense {
                    sense_key: 0x05,
                    asc: 0x6F,
                    ascq: 0x03,
                }),
            });
        }
        let n = usize::from(count) * 2048;
        for (at, sector) in (lba..).zip(buf[..n].chunks_mut(2048)) {
            match &self.crackable {
                Some((clba, crackable)) if *clba == at => sector.copy_from_slice(crackable),
                _ => sector.copy_from_slice(&self.fill),
            }
        }
        Ok(n)
    }
}

// CSS has no loss term of its own: a pack whose crib is false is descrambled with the cached key,
// and neither counted nor failed.
#[test]
fn a_crib_false_positive_is_no_loss_at_the_decrypt_seam() {
    let mut sector = false_positive_scrambled_pack();
    let mut keys = DecryptKeys::Css {
        title_key: [0xAA; 5],
    };
    let lost = crate::decrypt::decrypt_sectors(&mut sector, &mut keys)
        .expect("a crib false positive must NOT fail the rip");
    assert_eq!(lost, 0);
    assert_eq!(sector[0x14] & 0x30, 0, "the seam must process the pack too");
}

// `resolve_dvd_title_key` is the SINGLE shared per-title CSS step both
// read paths call. Crack path: a None-keyed MPEG-PS title with a
// crackable sector installs a Css key that round-trips it.
#[test]
fn resolve_dvd_title_key_cracks_none_mpegps() {
    let title_key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let seed = [0x11, 0x22, 0x33, 0x44, 0x55];
    let crackable = crackable_sector(&title_key, &seed, 8);
    let mut src = MockSource::new(0x00);
    src.crackable = Some((1003, crackable));
    let extents = [parts::extent(1000, 50)];
    let mut keys = DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        ContentFormat::DvdPs,
        false,
        None,
    )
    .expect("crackable title resolves");
    match keys {
        DecryptKeys::Css { title_key: got } => {
            assert_eq!(got, title_key, "installed key must be the cracked key")
        }
        _ => panic!("expected Css key"),
    }
}

/// Hard-fail path: a scrambled-but-uncrackable `None`-keyed MPEG-PS title must
/// return `CssKeyMissing`, never leave `keys` as `None` (which would mux
/// scrambled bytes as plaintext — the 328k-decode-error corruption).
#[test]
fn resolve_dvd_title_key_scrambled_uncrackable_hard_fails() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true; // every read CSS-locked → ScrambledUncracked
    let extents = [parts::extent(0, 4)];
    let mut keys = DecryptKeys::None;
    let err = resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        ContentFormat::DvdPs,
        false,
        None,
    )
    .expect_err("scrambled-uncrackable must hard-fail");
    // The Error::CssKeyMissing flattens into io::Error carrying its E-code
    // (7023) in the message — assert that specific code survived.
    assert!(
        err.to_string()
            .contains(&format!("E{}", crate::error::E_CSS_KEY_MISSING)),
        "must surface CssKeyMissing (E{}), got: {err}",
        crate::error::E_CSS_KEY_MISSING
    );
    assert!(
        matches!(keys, DecryptKeys::None),
        "keys must stay None on hard-fail (never a scrambled-passthrough key)"
    );
}

// The decrypted-HD-DVD regression end to end: its 0xBF RDI nav packs must not flip
// `saw_scrambled` (no CSS exists on HD-DVD), else the scan hard-fails a good disc with
// CssKeyMissing (E7023).
#[test]
fn resolve_dvd_title_key_decrypted_hddvd_rdi_packs_scan_clean_no_e7023() {
    // 0x14 bits set, but a 0xBF nav pack.
    let mut src = MockSource::of(0x30, crate::consts::pes_stream_id::PRIVATE_STREAM_2);
    let extents = [parts::extent(0, 64)];
    let mut keys = DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        8,
        ContentFormat::MpegPs,
        false,
        None,
    )
    .expect("a decrypted HD-DVD's RDI nav packs are not CSS — the scan must not hard-fail");
    assert!(
        matches!(keys, DecryptKeys::None),
        "no CSS key exists on an HD-DVD; keys must stay None and the title mux clean"
    );
    assert!(
        src.reads.borrow().is_empty(),
        "an HD DVD title never enters the crack"
    );
}

// The same 0xBF packs on a DVD title (where the crack does run) still are not CSS.
#[test]
fn resolve_dvd_title_key_dvd_nav_packs_scan_clean() {
    let mut src = MockSource::of(0x30, crate::consts::pes_stream_id::PRIVATE_STREAM_2);
    let extents = [parts::extent(0, 64)];
    let mut keys = DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        8,
        ContentFormat::DvdPs,
        false,
        None,
    )
    .expect("nav packs are never scrambled");
    assert!(matches!(keys, DecryptKeys::None));
    assert!(!src.reads.borrow().is_empty(), "a DVD title is scanned");
}

/// `raw` is deliberate ciphertext passthrough: even a scrambled-uncrackable
/// title must return `Ok` and leave `keys` untouched (`None`) — no crack, no
/// hard-fail. This is the `--raw` guarantee.
#[test]
fn resolve_dvd_title_key_raw_skips_crack_and_never_fails() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true;
    let extents = [parts::extent(0, 4)];
    let mut keys = DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        ContentFormat::DvdPs,
        true, // raw
        None,
    )
    .expect("raw must never hard-fail");
    assert!(
        matches!(keys, DecryptKeys::None),
        "raw must leave keys None (no descramble)"
    );
    assert!(
        src.reads.borrow().is_empty(),
        "raw must not read any sector for a crack"
    );
}

/// AACS gate: an MPEG-PS title carrying `Aacs` keys (HD-DVD `.evo`) must be
/// left untouched — resolve only fires on `None` keys, never overwriting a
/// real key set or cracking AACS ciphertext as CSS.
#[test]
fn resolve_dvd_title_key_leaves_aacs_untouched() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true; // would hard-fail IF it ran the crack
    let extents = [parts::extent(0, 4)];
    let aacs = DecryptKeys::Aacs {
        unit_keys: vec![(0, [0u8; 16])],
        format: ContentFormat::MpegPs,
    };
    let css = DecryptKeys::Css { title_key: [7; 5] };
    // DvdPs, so only the held keys keep the crack from running.
    for mut keys in [aacs, css] {
        let held = std::mem::discriminant(&keys);
        resolve_dvd_title_key(
            &mut src,
            &extents,
            &mut keys,
            4,
            ContentFormat::DvdPs,
            false,
            None,
        )
        .expect("held keys must be left untouched, not cracked");
        assert_eq!(std::mem::discriminant(&keys), held, "keys must survive");
        if let DecryptKeys::Css { title_key } = keys {
            assert_eq!(title_key, [7; 5]);
        }
    }
    assert!(
        src.reads.borrow().is_empty(),
        "held keys must not trigger a crack"
    );
}

/// Clear DVD: a `None`-keyed MPEG-PS title with no scrambled sector stays
/// `None` (a mux no-op) and returns `Ok` — genuinely-unencrypted DVDs pass.
#[test]
fn resolve_dvd_title_key_clear_dvd_stays_none() {
    let mut src = MockSource::new(0x00); // all-clear sectors
    let extents = [parts::extent(0, 4)];
    let mut keys = DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        ContentFormat::DvdPs,
        false,
        None,
    )
    .expect("clear DVD passes");
    assert!(
        matches!(keys, DecryptKeys::None),
        "a clear DVD must keep None keys"
    );
}

// A cancelled crack (user Stop mid-scan) must surface as Halted, not be
// misread from the truncated scan as Unencrypted or ScrambledUncracked.
#[test]
fn resolve_dvd_title_key_halt_surfaces_as_halted_not_a_verdict() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true; // without the halt guard this would be ScrambledUncracked
    let extents = [parts::extent(0, 4)];
    let halt = Halt::new();
    halt.cancel(); // Stop already pressed
    let mut keys = DecryptKeys::None;
    let err = resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        ContentFormat::DvdPs,
        false,
        Some(&halt),
    )
    .expect_err("a cancelled crack must return an error");
    assert!(
        err.to_string()
            .contains(&format!("E{}", crate::error::E_HALTED)),
        "cancelled crack must surface Halted (E{}), got: {err}",
        crate::error::E_HALTED
    );
}

// A drive-level Stop (a read returning `Halted`) ends the scan at once and
// reports Halted — not a failed batch that grinds on into ScrambledUncracked.
#[test]
fn a_halted_read_stops_the_scan_and_reports_halted() {
    struct StopsDrive(u32);
    impl SectorSource for StopsDrive {
        fn read_sectors(&mut self, _l: u32, _c: u16, _b: &mut [u8], _r: bool) -> Result<usize> {
            self.0 += 1;
            Err(Error::Halted)
        }
    }
    let ext = [parts::extent(100, 64)];
    let mut src = StopsDrive(0);
    let out = crack_key_outcome(&mut src, &ext, 16, None);
    assert!(matches!(out, CrackOutcome::Halted), "got {out:?}");
    assert_eq!(src.0, 1, "no read after the Stop");
}

// A dead bus or a source that is gone ends the crack scan at that read, with the error itself:
// it is neither ground through the sector budget nor taken for a clear or dirty disc.
#[test]
fn a_dead_bus_ends_the_crack_scan_at_once() {
    // Clear sectors up to `dies_at`, then nothing but the fault.
    struct Dies {
        reads: u32,
        dies_at: u32,
        fault: fn() -> Error,
    }
    impl SectorSource for Dies {
        fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            self.reads += 1;
            if lba >= self.dies_at {
                return Err((self.fault)());
            }
            buf[..usize::from(n) * 2048].fill(0);
            Ok(usize::from(n) * 2048)
        }
    }
    let faults: [fn() -> Error; 4] = [
        || Error::ScsiError {
            opcode: 0x28,
            status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
            sense: None,
        },
        || Error::IoError {
            source: std::io::Error::from(std::io::ErrorKind::Other),
        },
        || Error::DeviceNotFound {
            path: String::new(),
        },
        || Error::SourceTerminated,
    ];
    let code_of = |e: &io::Error| crate::error::error_code(e).unwrap_or(crate::error::E_IO_ERROR);
    let extents = [parts::extent(0, 10_000)];
    for fault in faults {
        for (dies_at, reads) in [(0, 1), (32, 3)] {
            let mut src = Dies {
                reads: 0,
                dies_at,
                fault,
            };
            let outcome = crack_key_outcome(&mut src, &extents, 16, None);
            assert!(
                matches!(&outcome, CrackOutcome::Unreadable(e) if code_of(e) == fault().code()),
                "{outcome:?}"
            );
            assert_eq!(src.reads, reads, "{outcome:?}");
        }
    }
}

#[test]
fn a_mostly_unread_title_says_so() {
    struct Head(Vec<u8>);
    impl SectorSource for Head {
        fn read_sectors(&mut self, lba: u32, c: u16, b: &mut [u8], _r: bool) -> Result<usize> {
            let (at, n) = (lba as usize * 2048, usize::from(c) * 2048);
            let Some(src) = self.0.get(at..at + n) else {
                return Err(Error::DiscRead {
                    sector: lba as u64,
                    status: None,
                    sense: None,
                });
            };
            b[..n].copy_from_slice(src);
            Ok(n)
        }
    }
    let mut src = Head(checkable_sectors(&[1, 2, 3, 4, 5], 4, 1).0);
    let extents = [parts::extent(0, 100)];
    let (got, events) =
        crate::testlog::capture(|| crack_title_key(&mut src, &extents, 1, None).map(|_| ()));
    let err = got.expect_err("no key");
    assert!(
        err.to_string()
            .contains(&format!("E{}", crate::error::E_CSS_KEY_MISSING)),
        "{err}"
    );
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "freemkv::css"
            && e.field("error_code").is_some()),
        "{events:?}"
    );
}
