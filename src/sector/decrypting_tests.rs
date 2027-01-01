use super::*;
use crate::error::Result;

/// Synthetic SectorSource that yields a deterministic byte
/// pattern keyed by LBA. Used to verify the decorator's
/// pass-through behaviour for `DecryptKeys::None`.
struct PatternedSource {
    capacity: u32,
}

impl PatternedSource {
    fn fill(lba: u32, count: u16, buf: &mut [u8]) {
        let bytes = count as usize * 2048;
        for (i, slot) in buf[..bytes].iter_mut().enumerate() {
            let abs = lba as u64 * 2048 + i as u64;
            *slot = ((abs.wrapping_mul(2654435761) >> 16) & 0xff) as u8;
        }
    }
}

impl SectorSource for PatternedSource {
    fn capacity_sectors(&self) -> u32 {
        self.capacity
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        Self::fill(lba, count, buf);
        Ok(count as usize * 2048)
    }
}

// N8: an uncrackable scrambled stream's E7023 is a verdict: a retry refuses again without
// a second crack scan (D3).
#[test]
fn a_css_refusal_is_kept_for_the_retry() {
    let mut pack: Vec<u8> = (0..2048u32)
        .map(|i| (i as u8).wrapping_mul(7) ^ 0x3C)
        .collect();
    pack[0x14] = 0x10;
    crate::css::dvd_pack_header(&mut pack, 0xE0);
    crate::css::lfsr::scramble_sector(&[0x11, 0x22, 0x33, 0x44, 0x55], &mut pack);
    let src = crate::test_util::MemSource::new(pack.repeat(4));
    let opts = StageOptions {
        raw: false,
        keys: None,
        ctx: Default::default(),
    };
    let mut stage = DecryptingSectorSource::new(src, Keying::detect(opts));
    let scans = crate::css::CRACK_SCANS.with(|n| n.get());
    let mut buf = vec![0u8; 2048];
    for _ in 0..2 {
        let e = stage.read_sectors(0, 1, &mut buf, false).unwrap_err();
        assert_eq!(e.code(), crate::error::E_CSS_KEY_MISSING);
    }
    assert_eq!(crate::css::CRACK_SCANS.with(|n| n.get()), scans + 1);
}

// Stale CPI is cleared only on clear TS: ciphertext that keeps a few syncs (the `is_clean`
// proof floor) stays flagged, while damaged packets do not hide a clear unit.
#[test]
fn stale_cpi_needs_half_the_packets_synced() {
    use crate::aacs::content::ALIGNED_UNIT_LEN;
    use crate::sector::stage::clear_ts;
    let pkt = crate::consts::BD_SOURCE_PACKET_BYTES;
    let mut unit: Vec<u8> = (0..ALIGNED_UNIT_LEN)
        .map(|i| (i * 13 + 5) as u8 | 1)
        .collect();
    for p in unit.chunks_mut(pkt) {
        p[0] |= 0xC0;
        p[4] = 0x47;
    }
    assert!(clear_ts(&unit));
    assert!(clear_ts(&unit[..20 * pkt]), "a clear partial tail");
    // Review #2: ten damaged packets of 31 leave a clear unit clear.
    for p in unit.chunks_mut(pkt).skip(1).take(10) {
        p[4] = 0x9D;
    }
    assert!(clear_ts(&unit), "ten damaged packets");
    for (i, p) in unit.chunks_mut(pkt).enumerate().skip(1) {
        p[4] = if i < 5 { 0x47 } else { 0x9D };
    }
    assert!(crate::aacs::content::is_clean(
        &unit,
        crate::disc::ContentFormat::BdTs
    ));
    assert!(!clear_ts(&unit), "four synced packets are not clear TS");
}

// A DecryptingSectorSource must relay its inner source's unmapped list.
#[test]
fn decrypting_source_forwards_unmapped_stream_files() {
    use crate::sector::bus_removal::test_support::{Reports, m2ts1};
    let w = DecryptingSectorSource::new(Reports(vec![m2ts1()]), DecryptKeys::None);
    crate::sector::bus_removal::test_support::assert_forwards(w);
}

#[test]
fn passthrough_with_no_keys() {
    let src = PatternedSource { capacity: 16 };
    let mut wrapped = DecryptingSectorSource::new(src, DecryptKeys::None);

    // capacity_sectors delegates.
    assert_eq!(wrapped.capacity_sectors(), 16);

    let mut got = vec![0u8; 4 * 2048];
    let n = wrapped.read_sectors(3, 4, &mut got, false).unwrap();
    assert_eq!(n, 4 * 2048);

    let mut expected = vec![0u8; 4 * 2048];
    PatternedSource::fill(3, 4, &mut expected);
    assert_eq!(got, expected);
}

#[test]
fn passthrough_set_speed_delegates() {
    struct SpeedRecorder {
        last: Option<u16>,
    }
    impl SectorSource for SpeedRecorder {
        fn capacity_sectors(&self) -> u32 {
            0
        }
        fn read_sectors(
            &mut self,
            _lba: u32,
            _count: u16,
            _buf: &mut [u8],
            _recovery: bool,
        ) -> Result<usize> {
            Ok(0)
        }
        fn set_speed(&mut self, kbs: u16) {
            self.last = Some(kbs);
        }
    }

    let mut wrapped = DecryptingSectorSource::new(SpeedRecorder { last: None }, DecryptKeys::None);
    wrapped.set_speed(7200);
    assert_eq!(wrapped.inner().last, Some(7200));
}

// Additional coverage:

use std::sync::{Arc, Mutex};

// Fills the full span with a CSS-scrambled-flagged sector but reports a
// shorter read (`report_n`); with a CSS key, only `buf[..report_n]` must
// be descrambled — bytes beyond it must stay exactly as filled.
struct ShortReportSource {
    report_n: usize,
}
impl ShortReportSource {
    fn fill_one(buf: &mut [u8]) {
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (i as u8).wrapping_mul(29).wrapping_add(3);
        }
        // A real DVD-Video pack header, or `is_scrambled_pack` skips the sector.
        buf[0x14] = 0x30; // scramble-control bits set → flags == 0x03
        crate::css::dvd_pack_header(buf, 0xE0);
    }
}
impl SectorSource for ShortReportSource {
    fn read_sectors(
        &mut self,
        _lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        for s in 0..count as usize {
            Self::fill_one(&mut buf[s * 2048..(s + 1) * 2048]);
        }
        Ok(self.report_n)
    }
}

/// Records the (lba, count, recovery) the decorator forwarded.
struct ArgRecorder {
    calls: Arc<Mutex<Vec<(u32, u16, bool)>>>,
}
impl SectorSource for ArgRecorder {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        self.calls.lock().unwrap().push((lba, count, recovery));
        let bytes = count as usize * 2048;
        buf[..bytes].fill(0);
        Ok(bytes)
    }
}

// A source whose read errors — the decorator must propagate it and NOT
// call decrypt afterward (over an unwritten buffer, at best wasted work,
// at worst a panic for a missing AACS key).
struct FailingSource;
impl SectorSource for FailingSource {
    fn read_sectors(
        &mut self,
        _lba: u32,
        _count: u16,
        _buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        Err(crate::error::Error::IoError {
            source: std::io::Error::from(std::io::ErrorKind::TimedOut),
        })
    }
}

// CSS is a no-op when the mode-2 subheader byte 0x14 scramble-control
// bits are clear (`css::lfsr::descramble_sector` early-returns on
// `flags == 0`), so the decorator must hand bytes back unchanged.
#[test]
fn css_unscrambled_sector_passes_through() {
    struct FixedSector {
        template: [u8; 2048],
    }
    impl SectorSource for FixedSector {
        fn read_sectors(
            &mut self,
            _lba: u32,
            count: u16,
            buf: &mut [u8],
            _recovery: bool,
        ) -> Result<usize> {
            let bytes = count as usize * 2048;
            for s in 0..count as usize {
                buf[s * 2048..(s + 1) * 2048].copy_from_slice(&self.template);
            }
            Ok(bytes)
        }
    }

    let mut template = [0u8; 2048];
    for (i, b) in template.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(13).wrapping_add(7);
    }
    // The PES scramble bits are clear, so the descrambler leaves this DVD pack alone.
    template[0..4].copy_from_slice(&[0, 0, 1, 0xBA]);
    template[4] = 0x44;
    template[0x0D] = 0xF8;
    template[0x0E..0x12].copy_from_slice(&[0, 0, 1, 0xE0]);
    template[0x14] = 0x80;
    assert!(crate::css::scrambled_at(&template).is_none());
    let mut flagged = template;
    flagged[0x14] = 0xB0;
    assert_eq!(crate::css::scrambled_at(&flagged), Some(0x14));
    let expected = template;

    let mut wrapped = DecryptingSectorSource::new(
        FixedSector { template },
        DecryptKeys::Css {
            title_key: [0x11, 0x22, 0x33, 0x44, 0x55],
        },
    );
    let mut got = [0u8; 2048];
    let n = wrapped.read_sectors(0, 1, &mut got, false).unwrap();
    assert_eq!(n, 2048);
    assert_eq!(
        got, expected,
        "unscrambled CSS sector (flags=0) must pass through untouched"
    );
}

// Decorator must decrypt only the reported `n` bytes, never full `buf`.
// With a CSS-flagged sector but n=0, the whole buffer must come back
// exactly as filled (`decrypt_sectors(&mut buf[..n], ...)`).
#[test]
fn decrypt_span_bounded_by_reported_n() {
    // Inner fills a CSS-scrambled-FLAGGED sector but reports n=0, so the
    // decrypt span is empty and the buffer must come back byte-identical.
    // A whole-`buf` decrypt would clear the scramble bits / XOR the data.
    let mut wrapped = DecryptingSectorSource::new(
        ShortReportSource { report_n: 0 },
        DecryptKeys::Css {
            title_key: [1, 2, 3, 4, 5],
        },
    );
    let mut expected = vec![0u8; 2048];
    ShortReportSource::fill_one(&mut expected);

    let mut got = vec![0u8; 2048];
    let n = wrapped.read_sectors(5, 1, &mut got, false).unwrap();
    assert_eq!(n, 0, "decorator must return the inner source's n");
    assert_eq!(
        got, expected,
        "with n=0 the decrypt span is empty; buffer must be untouched"
    );
    // Belt-and-braces: the scramble flag bits must still be set
    // (a whole-buf descramble would have cleared them).
    assert_eq!(got[0x14] & 0x30, 0x30, "scramble flags must remain set");
}

/// lba / count / recovery must be forwarded to the inner source
/// verbatim. Grounding: `read_sectors` calls
/// `self.inner.read_sectors(lba, count, buf, recovery)`.
#[test]
fn args_forwarded_verbatim() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut wrapped = DecryptingSectorSource::new(
        ArgRecorder {
            calls: calls.clone(),
        },
        DecryptKeys::None,
    );
    let mut buf = vec![0u8; 2 * 2048];
    wrapped.read_sectors(12345, 2, &mut buf, true).unwrap();
    wrapped.read_sectors(0, 1, &mut buf, false).unwrap();
    assert_eq!(
        *calls.lock().unwrap(),
        vec![(12345, 2, true), (0, 1, false)],
        "lba/count/recovery must pass through unchanged"
    );
}

// Records the fua flag of every read; the default read_sectors_fua drops it.
struct FuaProbe {
    fua: Vec<bool>,
}
impl SectorSource for FuaProbe {
    fn read_sectors(&mut self, _: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let n = count as usize * 2048;
        buf[..n].fill(0);
        Ok(n)
    }
    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        self.fua.push(fua);
        self.read_sectors(lba, count, buf, recovery)
    }
}

// Pass-N FUA recovery must reach the drive through the decrypting decorator.
#[test]
fn read_sectors_fua_forwards_fua_to_the_inner_source() {
    let mut d = DecryptingSectorSource::new(FuaProbe { fua: vec![] }, DecryptKeys::None);
    let mut buf = vec![0u8; 2048];
    d.read_sectors_fua(0, 1, &mut buf, true, true).unwrap();
    d.read_sectors_fua(0, 1, &mut buf, true, false).unwrap();
    assert_eq!(d.inner().fua, [true, false]);
}

// The decorator reports its inner's answer, not a constant: over a prefetcher it is false.
#[test]
fn random_access_follows_the_inner_source() {
    let _serial = crate::sector::prefetched::holder_test_lock();
    let ext = vec![crate::disc::Extent {
        start_lba: 0,
        sector_count: 6,
    }];
    let inner = ArgRecorder {
        calls: Arc::new(Mutex::new(Vec::new())),
    };
    let pf = crate::sector::PrefetchedSectorSource::new(inner, ext, 3, &crate::ctx::Ctx::default())
        .unwrap();
    let d = DecryptingSectorSource::new(pf, DecryptKeys::None);
    assert!(!d.random_access());
    let d = DecryptingSectorSource::new(FuaProbe { fua: vec![] }, DecryptKeys::None);
    assert!(d.random_access());
}

/// A read error from the inner source must propagate unchanged.
/// Grounding: the `?` on the inner read in `read_sectors`.
#[test]
fn inner_read_error_propagates() {
    let mut wrapped = DecryptingSectorSource::new(FailingSource, DecryptKeys::None);
    let mut buf = vec![0u8; 2048];
    let r = wrapped.read_sectors(0, 1, &mut buf, false);
    let err = r.expect_err("inner error must propagate");
    let io: std::io::Error = err.into();
    assert_eq!(io.kind(), std::io::ErrorKind::TimedOut);
}

// AACS reaching decrypt without an installed key map must fail loud
// (DecryptFailed), not silently return still-encrypted bytes — even with an
// empty key pool (the map-only model: no map ⇒ always an error).
#[test]
fn aacs_without_key_map_and_empty_pool_errors() {
    let src = PatternedSource { capacity: 16 };
    let mut wrapped = DecryptingSectorSource::new(
        src,
        DecryptKeys::Aacs {
            unit_keys: Vec::new(),
            format: crate::disc::ContentFormat::BdTs,
        },
    );
    // On the unit grid, so the alignment gate passes and the mapless arm answers.
    wrapped.set_unit_base(0);
    let mut buf = vec![0u8; 2048];
    let r = wrapped.read_sectors(0, 1, &mut buf, false);
    let err = r.expect_err("missing unit key must error, not pass through encrypted");
    assert_eq!(
        err.code(),
        crate::error::Error::DecryptFailed.code(),
        "must surface DecryptFailed"
    );
}

// Yields one clear AACS aligned unit (6144 bytes = 3 sectors) with TS
// sync bytes at the BD-TS stride; `is_clean` reports it unscrambled, so
// decrypt reaches the per-unit closure — isolating key LOOKUP failures.
struct ClearUnitSource;
impl SectorSource for ClearUnitSource {
    fn read_sectors(
        &mut self,
        _lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        let bytes = count as usize * 2048;
        buf[..bytes].fill(0);
        // BD-TS sync byte at offset 4 of every 192-byte packet.
        let mut off = 4usize;
        while off < bytes {
            buf[off] = 0x47;
            off += 192;
        }
        Ok(bytes)
    }
}

// set_keys must replace the active keys mid-life. Uses a CSS-scrambled
// sector: under CSS the descrambler XORs data and clears scramble flags;
// under None bytes pass through — flipping keys must change which runs.
#[test]
fn set_keys_swaps_active_keys() {
    struct ScrambledSector {
        template: [u8; 2048],
    }
    impl SectorSource for ScrambledSector {
        fn read_sectors(
            &mut self,
            _lba: u32,
            count: u16,
            buf: &mut [u8],
            _recovery: bool,
        ) -> Result<usize> {
            let bytes = count as usize * 2048;
            for s in 0..count as usize {
                buf[s * 2048..(s + 1) * 2048].copy_from_slice(&self.template);
            }
            Ok(bytes)
        }
    }

    // Build a sector flagged as scrambled (bits 4-5 of byte 0x14
    // set) with non-zero payload so the keystream XOR is visible.
    let mut template = [0u8; 2048];
    for (i, b) in template.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(29).wrapping_add(3);
    }
    // Real scrambled DVD sectors are MPEG-2 PS packs; the scramble policy
    // requires the pack start code as well as the flag bits.
    template[0x00..0x04].copy_from_slice(&[0x00, 0x00, 0x01, 0xBA]);
    template[4] = 0x44; // '01': a 13818-1 pack
    template[0x0D] = 0xF8; // pack_stuffing_length 0
    template[0x14] = 0x30; // scramble bits (4-5) set → flags == 0x03
    crate::css::dvd_pack_header(&mut template, 0xE0);
    let pristine = template;

    // Start with None → pass-through (no descramble, flags stay set).
    let mut wrapped = DecryptingSectorSource::new(ScrambledSector { template }, DecryptKeys::None);
    let mut got = [0u8; 2048];
    wrapped.read_sectors(0, 1, &mut got, false).unwrap();
    assert_eq!(
        got, pristine,
        "None keys must pass the sector through unchanged"
    );
    assert_eq!(
        got[0x14] & 0x30,
        0x30,
        "None must leave the scramble flags set"
    );

    // Swap to a CSS key: now the descrambler runs and must clear the
    // scramble flags (and XOR the data region), so the bytes differ.
    wrapped.set_keys(DecryptKeys::Css {
        title_key: [0xa1, 0xb2, 0xc3, 0xd4, 0xe5],
    });
    let mut got2 = [0u8; 2048];
    wrapped.read_sectors(0, 1, &mut got2, false).unwrap();
    assert_eq!(
        got2[0x14] & 0x30,
        0x00,
        "CSS descramble must clear the scramble-control bits"
    );
    assert_ne!(
        &got2[128..2048],
        &pristine[128..2048],
        "CSS descramble must alter the encrypted data region"
    );
}

// Unit-alignment guard is AACS-only; a CSS read (per-sector, stateless)
// must not be gated on a 3-sector boundary — lba 1 must read fine. Guard
// is inside `matches!(self.keys, DecryptKeys::Aacs { .. })`.
#[test]
fn css_start_lba_not_unit_gated() {
    let mut wrapped = DecryptingSectorSource::new(
        ClearUnitSource,
        DecryptKeys::Css {
            title_key: [0u8; 5],
        },
    );
    let mut buf = vec![0u8; 2048];
    // lba 1 (not a multiple of 3) must succeed under CSS — no AACS gate.
    let n = wrapped.read_sectors(1, 1, &mut buf, false).unwrap();
    assert_eq!(n, 2048, "CSS reads must not be unit-alignment gated");
}

// The clear 6144-byte AACS unit `encrypt_aacs_unit` encrypts: zeroes
// except TS sync 0x47 at the BD-TS stride and CPI bits on byte 0. Exposed
// separately so decrypt tests can assert byte-exact plaintext recovery.
fn clear_aacs_unit() -> Vec<u8> {
    let mut unit = vec![0u8; crate::aacs::content::ALIGNED_UNIT_LEN];
    let mut off = 4;
    while off < unit.len() {
        unit[off] = 0x47;
        off += 192;
    }
    // CPI bits on byte 0 so it reads as encrypted; set before key derivation.
    unit[0] |= 0xC0;
    unit
}

/// Build a clear 6144-byte AACS unit (TS syncs at the BD-TS stride) then
/// encrypt it under `unit_key` so `aacs::content::decrypt_unit` recovers it.
fn encrypt_aacs_unit(unit_key: &[u8; 16]) -> Vec<u8> {
    let mut unit = clear_aacs_unit();
    assert!(
        crate::aacs::content::encrypt_unit(&mut unit, unit_key),
        "a full-length unit must encrypt"
    );
    unit
}

/// `into_inner` / `inner` / `inner_mut` must hand back the original
/// source unchanged. Grounding: the accessor methods.
#[test]
fn inner_accessors_round_trip() {
    let src = PatternedSource { capacity: 42 };
    let mut wrapped = DecryptingSectorSource::new(src, DecryptKeys::None);
    assert_eq!(wrapped.inner().capacity_sectors(), 42);
    assert_eq!(wrapped.inner_mut().capacity_sectors(), 42);
    let recovered = wrapped.into_inner();
    assert_eq!(recovered.capacity_sectors(), 42);
}

/// Source that returns a fixed unit's bytes for any read.
struct FixedUnit {
    unit: Vec<u8>,
}
impl SectorSource for FixedUnit {
    fn read_sectors(
        &mut self,
        _lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        let bytes = count as usize * 2048;
        buf[..bytes].copy_from_slice(&self.unit);
        Ok(bytes)
    }
}

// End-to-end AACS: an encrypted unit read through the decorator with a
// matching AacsKeyMap comes back as the known plaintext — the shipping
// mapped-decrypt path, previously covered only via the deleted reactive path.
#[test]
fn aacs_decorator_decrypts_encrypted_unit_via_map() {
    let key = [0x5Au8; 16];
    let unit = encrypt_aacs_unit(&key);
    let src = FixedUnit { unit };
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = std::sync::Arc::new(crate::decrypt::AacsKeyMap::from_ranges(vec![(
        0,
        u32::MAX,
        0,
    )]));
    let mut dec = DecryptingSectorSource::new(src, Keying::ring(keys, map, None));
    dec.set_unit_base(0);
    let mut buf = vec![0u8; crate::aacs::content::ALIGNED_UNIT_LEN];
    let n = dec.read_sectors(0, 3, &mut buf, false).unwrap();
    assert_eq!(n, crate::aacs::content::ALIGNED_UNIT_LEN);
    // The plaintext is fully known, so assert byte-exact recovery rather than
    // spot-checking the TS syncs: checking only 0x47 at the 192-byte stride let
    // corruption anywhere in the other 6112 bytes pass undetected.
    assert_eq!(
        buf,
        crate::aacs::content::cpi_cleared(clear_aacs_unit()),
        "the decrypted unit must equal the known plaintext byte-for-byte"
    );
}

/// An AACS decorator built WITHOUT a key map must fail loud on the first unit —
/// the map is mandatory for AACS (it decrypts only via the mapped path). Guards
/// the class of bug the TrueHD probe shipped (a mapless AACS `DecryptingSectorSource`).
#[test]
fn aacs_decorator_without_map_fails_loud() {
    let key = [0x5Au8; 16];
    let unit = encrypt_aacs_unit(&key);
    let src = FixedUnit { unit };
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let mut dec = DecryptingSectorSource::new(src, keys); // no key map
    dec.set_unit_base(0);
    let mut buf = vec![0u8; crate::aacs::content::ALIGNED_UNIT_LEN];
    let err = dec
        .read_sectors(0, 3, &mut buf, false)
        .expect_err("AACS decorator with no key map must fail loud");
    assert_eq!(err.code(), crate::error::Error::DecryptFailed.code());
}

// `with_content_ranges` contract: an encrypted unit whose LBA is OUTSIDE the
// disc's content extents passes through untouched (never decrypted). Before the
// fix the mapped path ignored the content map, so this unit was decrypted.
#[test]
fn content_ranges_pass_through_units_outside_encrypted_extents() {
    let key = [0x5Au8; 16];
    let unit = encrypt_aacs_unit(&key);
    let ciphertext = unit.clone();
    let src = FixedUnit { unit };
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = std::sync::Arc::new(crate::decrypt::AacsKeyMap::from_ranges(vec![(
        0,
        u32::MAX,
        0,
    )]));
    // Content covers a DIFFERENT extent (LBA 300..303); LBA 0 is outside it.
    let ranges: Arc<[(u32, u32)]> = Arc::from(vec![(300u32, 3u32)].into_boxed_slice());
    let mut dec =
        DecryptingSectorSource::new(src, Keying::ring(keys, map, None)).with_content_ranges(ranges);
    let mut buf = vec![0u8; crate::aacs::content::ALIGNED_UNIT_LEN];
    let n = dec.read_sectors(0, 3, &mut buf, false).unwrap();
    assert_eq!(n, crate::aacs::content::ALIGNED_UNIT_LEN);
    assert_eq!(
        buf, ciphertext,
        "a unit outside the content extents must pass through untouched"
    );
}

// With content ranges set, a NON-aligned read that touches no content extent is
// clear filesystem — it must NOT trip the AACS unit-alignment gate (which would
// otherwise fail loud for any AACS read at a misaligned LBA).
#[test]
fn content_ranges_exempt_out_of_content_read_from_alignment_gate() {
    let src = PatternedSource { capacity: 16 };
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, [0u8; 16])],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = std::sync::Arc::new(crate::decrypt::AacsKeyMap::from_ranges(vec![(300, 303, 0)]));
    let ranges: Arc<[(u32, u32)]> = Arc::from(vec![(300u32, 3u32)].into_boxed_slice());
    let mut dec =
        DecryptingSectorSource::new(src, Keying::ring(keys, map, None)).with_content_ranges(ranges);
    let mut buf = vec![0u8; 2048];
    // LBA 1 is misaligned AND outside content → passes through, no DecryptFailed.
    let n = dec
        .read_sectors(1, 1, &mut buf, false)
        .expect("a misaligned clear read outside content must not be gated");
    assert_eq!(n, 2048);
    let mut expected = vec![0u8; 2048];
    PatternedSource::fill(1, 1, &mut expected);
    assert_eq!(buf, expected, "clear out-of-content bytes pass through");
}

// Records whether the inner source was read at all.
struct CountingSource(Arc<std::sync::atomic::AtomicUsize>);
impl SectorSource for CountingSource {
    fn read_sectors(&mut self, _l: u32, c: u16, b: &mut [u8], _r: bool) -> Result<usize> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let n = c as usize * 2048;
        b[..n].fill(0);
        Ok(n)
    }
}

// The AACS unit-alignment gate rejects a misaligned content read BEFORE the
// inner read (misaligned units would silently mis-decrypt), measured from
// `unit_base`, not absolute LBA 0.
#[test]
fn aacs_alignment_gate_rejects_misaligned_reads_relative_to_unit_base() {
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, [0u8; 16])],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = std::sync::Arc::new(crate::decrypt::AacsKeyMap::from_ranges(vec![(
        0,
        u32::MAX,
        0,
    )]));
    let mut dec =
        DecryptingSectorSource::new(CountingSource(reads.clone()), Keying::ring(keys, map, None));
    dec.set_unit_base(0);
    let mut buf = vec![0u8; crate::aacs::content::ALIGNED_UNIT_LEN];
    let err = dec
        .read_sectors(1, 3, &mut buf, false)
        .expect_err("LBA 1 is misaligned against base 0");
    assert_eq!(err.code(), crate::error::Error::DecryptFailed.code());
    assert_eq!(
        reads.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "rejected before touching the drive"
    );

    // Base 1: LBA 4 is aligned (4 - 1 = 3), LBA 3 is not.
    dec.set_unit_base(1);
    dec.read_sectors(4, 3, &mut buf, false)
        .expect("aligned relative to unit_base");
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(dec.read_sectors(3, 3, &mut buf, false).is_err());
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// A file whose first sector is LBA 1001 (1001 % 3 == 2): two encrypted units on
// its own grid (1001, 1004), zeroes elsewhere.
struct MisalignedFile(Vec<u8>);
const FILE_LBA: u32 = 1001;
impl SectorSource for MisalignedFile {
    fn read_sectors(&mut self, lba: u32, c: u16, b: &mut [u8], _r: bool) -> Result<usize> {
        for i in 0..c as usize {
            let rel = (lba as usize + i).wrapping_sub(FILE_LBA as usize) * 2048;
            let dst = &mut b[i * 2048..(i + 1) * 2048];
            match self.0.get(rel..rel + 2048) {
                Some(src) => dst.copy_from_slice(src),
                None => dst.fill(0),
            }
        }
        Ok(c as usize * 2048)
    }
}

fn misaligned_file_source() -> DecryptingSectorSource<MisalignedFile> {
    let key = [0x5Au8; 16];
    let mut data = encrypt_aacs_unit(&key);
    data.extend(encrypt_aacs_unit(&key));
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = Arc::new(crate::decrypt::AacsKeyMap::from_ranges(vec![(
        FILE_LBA,
        FILE_LBA + 6,
        0,
    )]));
    DecryptingSectorSource::new(MisalignedFile(data), Keying::ring(keys, map, None))
        .with_content_ranges(Arc::from(vec![(FILE_LBA, 6u32)]))
}

// No default grid: an AACS content read before any `set_unit_base` fails loud,
// never decrypts on the disc-LBA-0 grid (1002 % 3 == 0 once passed the gate).
#[test]
fn aacs_content_read_without_unit_base_fails_loud() {
    let mut dec = misaligned_file_source();
    let mut buf = vec![0u8; 2 * crate::aacs::content::ALIGNED_UNIT_LEN];
    let r = dec.read_sectors(FILE_LBA + 1, 6, &mut buf, false);
    assert!(
        matches!(r, Err(crate::error::Error::DecryptFailed)),
        "no unit base must be DecryptFailed, got {r:?}"
    );
}

// A wrong explicit base (disc grid) cuts chunks across real units: a flagged chunk's seed
// has no TS sync at byte 4, so no key opens it. Like any damaged unit it is blanked and
// counted, never E7013 (1.7.7 muxed through; "multi pass shouldn't error").
#[test]
fn aacs_read_on_wrong_unit_grid_is_blanked_not_e7013() {
    let mut dec = misaligned_file_source();
    let mut buf = vec![0u8; 2 * crate::aacs::content::ALIGNED_UNIT_LEN];
    dec.set_unit_base(FILE_LBA + 1);
    let mut raw = vec![0u8; buf.len()];
    dec.inner_mut()
        .read_sectors(FILE_LBA + 1, 6, &mut raw, false)
        .unwrap();
    let flagged: Vec<usize> = (0..2).filter(|&u| raw[u * 6144] & 0xC0 != 0).collect();
    assert!(
        !flagged.is_empty(),
        "the fixture cuts at least one flagged chunk"
    );
    dec.read_sectors(FILE_LBA + 1, 6, &mut buf, false)
        .expect("an off-grid read is blanked, never E7013");
    for &u in &flagged {
        assert!(
            buf[u * 6144..(u + 1) * 6144].iter().all(|&b| b == 0),
            "unit {u} blanked"
        );
    }
    assert_eq!(dec.blanked_units(), flagged.len() as u64);

    // The file's own grid decrypts both units byte-exact.
    dec.set_unit_base(FILE_LBA);
    dec.read_sectors(FILE_LBA, 6, &mut buf, false)
        .expect("file-grid read decrypts");
    let mut want = clear_aacs_unit();
    want.extend(clear_aacs_unit());
    assert_eq!(buf, crate::aacs::content::cpi_cleared(want));
}

// A file at FILE_LBA of `units` units under one key; `damaged` units have a garbage seed.
fn damaged_file_source(units: u32, damaged: &[u32]) -> DecryptingSectorSource<MisalignedFile> {
    damaged_file_source_mapped(units, damaged, units)
}

// The same, with a key map over the first `mapped` units only.
fn damaged_file_source_mapped(
    units: u32,
    damaged: &[u32],
    mapped: u32,
) -> DecryptingSectorSource<MisalignedFile> {
    let key = [0x5Au8; 16];
    let mut data = Vec::new();
    for u in 0..units {
        let mut unit = encrypt_aacs_unit(&key);
        if damaged.contains(&u) {
            crate::test_util::damage_unit_seed(&mut unit);
        }
        data.extend(unit);
    }
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let end = FILE_LBA + mapped * 3;
    let map = Arc::new(crate::decrypt::AacsKeyMap::from_ranges(vec![(
        FILE_LBA, end, 0,
    )]));
    let mut dec = DecryptingSectorSource::new(MisalignedFile(data), Keying::ring(keys, map, None));
    dec.set_unit_base(FILE_LBA);
    dec
}

// Read `units` units from unit `from` of the damaged file.
fn read_units(
    dec: &mut DecryptingSectorSource<MisalignedFile>,
    from: u32,
    units: u32,
) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; units as usize * crate::aacs::content::ALIGNED_UNIT_LEN];
    dec.read_sectors(FILE_LBA + from * 3, (units * 3) as u16, &mut buf, false)?;
    Ok(buf)
}

/// A lone unit whose seed is damaged, among units that decrypt on the grid, is a hole
/// (zeros), never E7013. KS-4 [BD] §3.10.1: "The first 16 bytes of each Aligned Unit is
/// used as the seed for calculating the Block Key." — no key opens a damaged seed.
#[test]
fn a_damaged_unit_seed_on_the_grid_is_a_hole() {
    assert!(
        crate::spec::keys::KS_4_SEED
            .text
            .contains("used as the seed")
    );
    let mut dec = damaged_file_source(3, &[1]);
    let buf = read_units(&mut dec, 0, 3).expect("read damage is not a key failure");
    let clear = crate::aacs::content::cpi_cleared(clear_aacs_unit());
    let ul = crate::aacs::content::ALIGNED_UNIT_LEN;
    assert_eq!(&buf[..ul], &clear[..]);
    assert!(
        buf[ul..2 * ul].iter().all(|&b| b == 0),
        "the damaged unit is a hole"
    );
    assert_eq!(&buf[2 * ul..], &clear[..]);
    assert_eq!(dec.blanked_units(), 1);
}

/// A blanked unit reaches the run: its loss counter and one `UnitBlanked` at the read's
/// LBA; a read with no damage reports nothing.
#[test]
fn blanked_units_are_reported_to_the_run() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let ctx =
        crate::ctx::Ctx::default().with_events(Arc::new(move |e: &crate::event::Event<'_>| {
            if let crate::event::Event::UnitBlanked { lba, units } = e {
                sink.lock().unwrap().push((*lba, *units));
            }
        }));
    let mut dec = damaged_file_source(4, &[1, 2]);
    dec.observe(&ctx);
    read_units(&mut dec, 0, 1).expect("intact unit");
    assert!(seen.lock().unwrap().is_empty(), "no damage, no event");
    assert_eq!(ctx.stats.snapshot().units_blanked, 0);
    read_units(&mut dec, 1, 2).expect("a damage cluster is blanked");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(u64::from(FILE_LBA) + 3, 2)],
        "one event: the read's LBA and the unit count"
    );
    assert_eq!(ctx.stats.snapshot().units_blanked, 2);
}

/// A cluster of damaged units is blanked and counted however it is read: alone, first,
/// with no intact unit around it. KS-2 [BD] §3.10.1: "Each MPEG source packet consists of
/// the TP_extra_header (4 bytes) and an MPEG Transport packet".
#[test]
fn a_cluster_of_damaged_units_is_blanked_and_counted() {
    assert!(
        crate::spec::keys::KS_2_ALIGNED_UNIT
            .text
            .contains("TP_extra_header (4 bytes)")
    );
    let mut dec = damaged_file_source(4, &[1, 2]);
    let buf = read_units(&mut dec, 1, 2).expect("a damage cluster is blanked, never E7013");
    assert_eq!(dec.blanked_units(), 2);
    assert!(buf.iter().all(|&b| b == 0), "both damaged units are holes");
}

/// A sweep's zero run need not be unit-aligned. A unit whose tail sectors are zero keeps
/// its seed: its head sector decrypts and the zeros stay zeros. A unit whose head sector is
/// zero lost its seed (KS-4 [BD] §3.10.1: "The first 16 bytes of each Aligned Unit is used
/// as the seed"), so its ciphertext rest is a hole too — never E7013, never ciphertext out.
#[test]
fn partial_zero_units_at_both_edges_of_a_run_are_holes() {
    let mut dec = damaged_file_source(4, &[]);
    dec.inner_mut().0[4 * 2048..7 * 2048].fill(0); // unit 1 sectors 1-2, unit 2 sector 0
    let buf = read_units(&mut dec, 0, 4).expect("a partial zero run is read damage");
    let clear = crate::aacs::content::cpi_cleared(clear_aacs_unit());
    let ul = crate::aacs::content::ALIGNED_UNIT_LEN;
    assert_eq!(&buf[..ul], &clear[..]);
    // Packets 0-9 lie wholly in unit 1's intact head sector (10 × 192 = 1920 bytes).
    assert_eq!(
        &buf[ul..ul + 1920],
        &clear[..1920],
        "the kept head decrypts"
    );
    assert!(
        buf[ul + 2112..2 * ul].iter().all(|&b| b == 0),
        "its zero tail stays zero"
    );
    assert!(
        buf[2 * ul..3 * ul].iter().all(|&b| b == 0),
        "a lost seed is a hole"
    );
    assert_eq!(&buf[3 * ul..], &clear[..]);
    assert_eq!(
        dec.blanked_units(),
        1,
        "the lost-seed unit; the kept head is not blanked"
    );
}

// An FMTS Even-phase segment of `units` units under `key`, the map pointing at `map_key`;
// units in `garbled` read back with a garbage head that kept the CPI flag and TS sync.
fn fmts_file_source(
    units: u32,
    garbled: &[u32],
    key: [u8; 16],
    map_key: [u8; 16],
) -> DecryptingSectorSource<MisalignedFile> {
    let mut data = Vec::new();
    for u in 0..units {
        let mut unit = encrypt_aacs_unit(&key);
        if garbled.contains(&u) {
            crate::test_util::damage_unit_seed(&mut unit);
            unit[4] = 0x47;
        }
        data.extend(unit);
    }
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, map_key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let end = FILE_LBA + units * 3;
    let map = crate::decrypt::AacsKeyMap::from_ranges_phased(vec![(
        FILE_LBA,
        end,
        0,
        crate::decrypt::Phase::Even,
    )]);
    let mut dec = DecryptingSectorSource::new(
        MisalignedFile(data),
        Keying::ring(keys, Arc::new(map), None),
    );
    dec.set_unit_base(FILE_LBA);
    dec
}

/// A lone FMTS unit that fails the correct-phase verify (a garbled head that kept its
/// sync) is damage: blanked and counted, never E7013, read with its segment or alone.
/// KS-3 [BD] §3.10.1: "A new CBC cipher chain is started for each Aligned Unit".
#[test]
fn a_lone_fmts_verify_failure_is_blanked_never_e7013() {
    let key = [0x5Au8; 16];
    let mut dec = fmts_file_source(4, &[2], key, key);
    let buf = read_units(&mut dec, 0, 4).expect("damage, not E7013");
    let ul = crate::aacs::content::ALIGNED_UNIT_LEN;
    let fmt = crate::disc::ContentFormat::BdTs;
    assert!(
        crate::aacs::content::is_clean(&buf[..ul], fmt),
        "unit 0 decrypts"
    );
    assert!(
        buf[2 * ul..3 * ul].iter().all(|&b| b == 0),
        "unit 2 blanked"
    );
    assert_eq!(dec.blanked_units(), 1);
    let alone = read_units(&mut dec, 2, 1).expect("alone, still damage");
    assert!(alone.iter().all(|&b| b == 0));
    assert_eq!(dec.blanked_units(), 2);
}

/// A wrong FMTS key fails every unit it keys: that stops E7013, never a blank.
#[test]
fn a_wrong_fmts_key_still_stops_e7013() {
    let mut dec = fmts_file_source(4, &[], [0x5Au8; 16], [0xCCu8; 16]);
    assert!(matches!(
        read_units(&mut dec, 0, 4),
        Err(crate::error::Error::DecryptFailed)
    ));
}

// ── HD DVD: the CPI in force where a read starts (`[HD]` §4.3) ──

type HdFault = Box<dyn Fn(u32, u16, usize) -> Option<crate::error::Error> + Send>;

// An HD DVD clip at LBA 0. `fault` judges each read by its range and how many came before it.
struct HdSource {
    data: Vec<u8>,
    fault: HdFault,
    reads: Vec<(u32, u16)>,
}

impl SectorSource for HdSource {
    fn capacity_sectors(&self) -> u32 {
        (self.data.len() / 2048) as u32
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let before = self.reads.len();
        self.reads.push((lba, count));
        if let Some(e) = (self.fault)(lba, count, before) {
            return Err(e);
        }
        let (at, n) = (lba as usize * 2048, count as usize * 2048);
        buf[..n].copy_from_slice(&self.data[at..at + n]);
        Ok(n)
    }
}

const HD_KT: [u8; 16] = [0x61; 16];

// `n` packs, clear and encrypted under Title Key 1: an NV_PCK at each of `navs`, every one
// with its own CPI, and audio packs, whose payload can be checked, after the first of them.
fn hd_clip(n: usize, navs: &[usize]) -> (Vec<u8>, Vec<u8>) {
    hd_av_clip(n, navs, |_| true)
}

// `hd_clip` with audio packs where `audio` says so, and video packs, which nothing can check,
// elsewhere.
fn hd_av_clip(n: usize, navs: &[usize], audio: impl Fn(usize) -> bool) -> (Vec<u8>, Vec<u8>) {
    use crate::aacs::hddvd::encrypt_pack;
    use crate::aacs::hddvd::tests::{audio_pack, cpi, nav_pack, video_pack};
    let (mut plain, mut enc) = (Vec::new(), Vec::new());
    let mut cur = cpi(1, 0);
    for i in 0..n {
        if navs.contains(&i) {
            cur = cpi(1, i as u32 + 1);
            plain.extend(nav_pack(&cur));
            enc.extend(nav_pack(&cur));
            continue;
        }
        let mut pack = match audio(i) {
            true => audio_pack(i as u8 | 1),
            false => video_pack(i as u8),
        };
        plain.extend_from_slice(&pack);
        encrypt_pack(&mut pack, &HD_KT, &cur);
        enc.extend(pack);
    }
    (plain, enc)
}

fn hd_reader(data: Vec<u8>, fault: HdFault) -> DecryptingSectorSource<HdSource> {
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(1, HD_KT)],
        format: crate::disc::ContentFormat::MpegPs,
    };
    let map = crate::decrypt::AacsKeyMap::from_ranges(vec![(0, u32::MAX, 0)]);
    let src = HdSource {
        data,
        fault,
        reads: Vec::new(),
    };
    DecryptingSectorSource::new(src, Keying::ring(keys, Arc::new(map), None))
}

fn no_fault() -> HdFault {
    Box::new(|_, _, _| None)
}

fn covers(lba: u32, n: u16, at: u32) -> bool {
    (lba..lba + u32::from(n)).contains(&at)
}

fn bad_sector(lba: u32) -> crate::error::Error {
    crate::error::Error::DiscRead {
        sector: u64::from(lba),
        status: None,
        sense: None,
    }
}

fn bus_fault() -> crate::error::Error {
    crate::error::Error::ScsiError {
        opcode: 0x28,
        status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    }
}

// `n` sectors at `lba`, which may start anywhere: the unit grid is the read's own.
fn hd_read(dec: &mut DecryptingSectorSource<HdSource>, lba: u32, n: u16) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; usize::from(n) * 2048];
    dec.set_unit_base(lba);
    dec.read_sectors(lba, n, &mut buf, false)?;
    Ok(buf)
}

fn packs(data: &[u8], from: usize, n: usize) -> &[u8] {
    &data[from * 2048..(from + n) * 2048]
}

// A read of clear packs alone does not look for the CPI, so it knows none: the read that
// continues it must look back, not take "unknown" for the CPI in force.
#[test]
fn an_unknown_hd_cpi_is_not_carried_to_the_next_read() {
    let (plain, mut enc) = hd_clip(9, &[0]);
    enc[5 * 2048..6 * 2048].copy_from_slice(packs(&plain, 5, 1));
    let mut dec = hd_reader(enc, no_fault());
    assert!(hd_read(&mut dec, 5, 1).unwrap() == packs(&plain, 5, 1));
    assert!(hd_read(&mut dec, 6, 3).unwrap() == packs(&plain, 6, 3));
    assert_eq!(dec.blanked_units(), 0);
}

// What the last NV_PCK said is carried, a CPI or none at all: no read is spent looking back.
#[test]
fn a_known_hd_cpi_is_carried_without_a_look_back() {
    let (plain, enc) = hd_clip(12, &[0]);
    let mut dec = hd_reader(enc.clone(), no_fault());
    assert!(hd_read(&mut dec, 0, 4).unwrap() == packs(&plain, 0, 4));
    assert!(hd_read(&mut dec, 4, 4).unwrap() == packs(&plain, 4, 4));
    assert_eq!(dec.inner().reads, [(0, 4), (4, 4)]);

    // An NV_PCK whose GCI packet (at byte 41) is too short for a CPI.
    let mut short = enc;
    short[45..47].copy_from_slice(&[0, 8]);
    let mut dec = hd_reader(short, no_fault());
    hd_read(&mut dec, 0, 4).unwrap();
    hd_read(&mut dec, 4, 4).unwrap();
    assert_eq!(dec.inner().reads, [(0, 4), (4, 4)]);
    assert_eq!(
        dec.blanked_bytes(),
        7 * 2048,
        "encrypted packs without a CPI"
    );
}

// The blanked tally is in 6144-byte units: seven 2048-byte packs are three, not seven.
#[test]
fn hddvd_blanked_packs_are_reported_in_whole_units() {
    let (_, mut short) = hd_clip(12, &[0]);
    short[45..47].copy_from_slice(&[0, 8]);
    let mut dec = hd_reader(short, no_fault());
    let ctx = crate::ctx::Ctx::default();
    dec.observe(&ctx);
    hd_read(&mut dec, 0, 4).unwrap();
    hd_read(&mut dec, 4, 4).unwrap();
    assert_eq!(dec.blanked_units(), 3);
    assert_eq!(ctx.stats.snapshot().units_blanked, 3);
}

// The look-back goes on past its first 64-sector step, and stops at the first NV_PCK it finds.
#[test]
fn the_hd_look_back_goes_past_its_first_step() {
    let (plain, enc) = hd_clip(203, &[0]);
    let mut dec = hd_reader(enc, no_fault());
    assert!(hd_read(&mut dec, 200, 3).unwrap() == packs(&plain, 200, 3));
    assert_eq!(
        dec.inner().reads,
        [(200, 3), (136, 64), (72, 64), (8, 64), (0, 8)]
    );
    assert_eq!(dec.blanked_units(), 0);

    let (plain, enc) = hd_clip(203, &[0, 190]);
    let mut dec = hd_reader(enc, no_fault());
    assert!(hd_read(&mut dec, 200, 3).unwrap() == packs(&plain, 200, 3));
    assert_eq!(dec.inner().reads, [(200, 3), (136, 64)]);
}

// A bad sector before the NV_PCK does not hide it; one after it does, and costs few reads.
#[test]
fn a_bad_sector_does_not_hide_a_nearer_nv_pck() {
    let (plain, enc) = hd_clip(103, &[0, 90]);
    let at = |bad: u32| -> HdFault {
        Box::new(move |lba, n, _| covers(lba, n, bad).then(|| bad_sector(bad)))
    };
    let mut dec = hd_reader(enc.clone(), at(60));
    assert!(hd_read(&mut dec, 100, 3).unwrap() == packs(&plain, 100, 3));
    assert_eq!(dec.blanked_units(), 0);

    let mut dec = hd_reader(enc, at(99));
    let got = hd_read(&mut dec, 100, 3).expect("damage never fails the read");
    assert!(got.iter().all(|&b| b == 0));
    assert_eq!(dec.blanked_bytes(), 3 * 2048);
    assert!(dec.inner().reads.len() <= 3, "{:?}", dec.inner().reads);
}

// A look-back that found nothing holds for the reads that continue it: the bad sector it ended
// at is not read again by each of them. A read elsewhere looks for itself.
#[test]
fn an_hd_look_back_that_found_nothing_is_not_repeated() {
    let (plain, enc) = hd_clip(115, &[0, 109]);
    let bad: HdFault = Box::new(|lba, n, _| covers(lba, n, 99).then(|| bad_sector(99)));
    let mut dec = hd_reader(enc, bad);
    hd_read(&mut dec, 100, 3).unwrap();
    let before = dec.inner().reads.len();
    assert!(before > 1, "it looked back");
    for at in [103, 106] {
        let got = hd_read(&mut dec, at, 3).unwrap();
        assert!(got.iter().all(|&b| b == 0), "no NV_PCK is known at {at}");
    }
    assert!(hd_read(&mut dec, 109, 6).unwrap() == packs(&plain, 109, 6));
    assert_eq!(
        dec.inner().reads[before..],
        [(103, 3), (106, 3), (109, 6)],
        "nothing but the reads asked for"
    );
    assert_eq!(dec.blanked_bytes(), 9 * 2048);
    hd_read(&mut dec, 103, 3).unwrap();
    assert!(dec.inner().reads.len() > before + 4, "it looked back again");
}

// A Stop or a dead source during the look-back ends the read; it is not damage.
#[test]
fn a_stop_or_a_dead_source_in_the_hd_look_back_ends_the_read() {
    let (_, enc) = hd_clip(103, &[0]);
    let ends: [fn() -> crate::error::Error; 3] = [
        || crate::error::Error::Halted,
        || crate::error::Error::SourceTerminated,
        bus_fault,
    ];
    for end in ends {
        let mut dec = hd_reader(
            enc.clone(),
            Box::new(move |_, _, before| (before > 0).then(end)),
        );
        let r = hd_read(&mut dec, 100, 3);
        assert_eq!(r.map_err(|e| e.code()), Err(end().code()));
        assert_eq!(dec.blanked_units(), 0, "nothing is counted as damage");
    }
}

// A sector that hangs the drive fails like a dead bus, but the drive still reads elsewhere:
// it is damage, and the read goes on.
#[test]
fn a_hanging_sector_in_the_hd_look_back_is_damage() {
    let (plain, enc) = hd_clip(103, &[0, 90]);
    let mut dec = hd_reader(
        enc,
        Box::new(|lba, n, _| covers(lba, n, 60).then(bus_fault)),
    );
    assert!(hd_read(&mut dec, 100, 3).unwrap() == packs(&plain, 100, 3));
}

// A zero-filled hole may have held an NV_PCK. The packs after it, in the next read or in one
// that looks back across it, are blanked and counted when the older CPI does not open them.
#[test]
fn an_hd_cpi_from_before_a_hole_is_checked_in_a_later_read() {
    let (plain, mut enc) = hd_clip(18, &[0, 10, 15]);
    enc[8 * 2048..12 * 2048].fill(0);
    let mut carried = hd_reader(enc.clone(), no_fault());
    hd_read(&mut carried, 0, 12).unwrap();
    let mut looked_back = hd_reader(enc, no_fault());
    for (how, dec) in [("carried", &mut carried), ("looked back", &mut looked_back)] {
        let got = hd_read(dec, 12, 6).unwrap();
        assert!(packs(&got, 0, 3).iter().all(|&b| b == 0), "{how}");
        assert!(packs(&got, 3, 3) == packs(&plain, 15, 3), "{how}");
        assert_eq!(dec.blanked_bytes(), 3 * 2048, "{how}");
    }

    // A hole that held no NV_PCK costs only itself.
    let (plain, mut enc) = hd_clip(18, &[0]);
    enc[8 * 2048..12 * 2048].fill(0);
    let mut dec = hd_reader(enc, no_fault());
    assert!(hd_read(&mut dec, 12, 6).unwrap() == packs(&plain, 12, 6));
    assert_eq!(dec.blanked_units(), 0);
}

// From a hole to the next NV_PCK all packs share one CPI. Packs that can be checked and do not
// open show that it changed in the hole: the video packs between them are blanked and counted.
#[test]
fn hd_video_after_a_hole_goes_with_the_packs_that_can_be_checked() {
    let (plain, mut enc) = hd_av_clip(30, &[0, 10, 20], |i| matches!(i, 13 | 16));
    enc[8 * 2048..12 * 2048].fill(0);
    let mut dec = hd_reader(enc, no_fault());
    let got = hd_read(&mut dec, 0, 30).unwrap();
    assert!(packs(&got, 0, 8) == packs(&plain, 0, 8), "before the hole");
    assert!(packs(&got, 8, 12).iter().all(|&b| b == 0), "after it");
    assert!(packs(&got, 20, 10) == packs(&plain, 20, 10), "next NV_PCK");
    assert_eq!(dec.blanked_bytes(), 8 * 2048);
    assert_eq!(dec.inner().reads, [(0, 30)], "the read holds the stretch");
}

// The verdict on the packs after a hole does not depend on how the reads divide them: the
// packs that can be checked may lie in a later read.
#[test]
fn an_hd_stretch_longer_than_a_read_has_one_verdict() {
    let (plain, mut enc) = hd_av_clip(30, &[0, 10, 20], |i| matches!(i, 18 | 19));
    enc[8 * 2048..12 * 2048].fill(0);
    let mut want = plain;
    want[8 * 2048..20 * 2048].fill(0);

    let mut dec = hd_reader(enc.clone(), no_fault());
    for at in (0..30).step_by(6) {
        let got = hd_read(&mut dec, at, 6).unwrap();
        assert!(got == packs(&want, at as usize, 6), "read at {at}");
    }
    assert_eq!(dec.blanked_bytes(), 8 * 2048);

    for at in 12..18 {
        let mut dec = hd_reader(enc.clone(), no_fault());
        let got = hd_read(&mut dec, at, 2).unwrap();
        assert!(got == packs(&want, at as usize, 2), "starting at {at}");
        assert_eq!(dec.blanked_bytes(), 2 * 2048, "starting at {at}");
    }
}

// The packs from a hole to the next NV_PCK go on in the split file's next extent, and so does
// the search for one that can be checked.
#[test]
fn an_hd_stretch_is_judged_across_the_extents_of_its_file() {
    // File `f` is recorded at 0..12 and 20..30, `g` between them. The hole takes the second
    // NV_PCK of `f` (its pack 5); no pack of its first extent can be checked.
    let f = hd_av_clip(22, &[0, 5, 20], |i| i >= 13);
    let g = hd_clip(8, &[0]);
    let lay = |f: &[u8], g: &[u8]| [packs(f, 0, 12), packs(g, 0, 8), packs(f, 12, 10)].concat();
    let (mut want, mut enc) = (lay(&f.0, &g.0), lay(&f.1, &g.1));
    enc[4 * 2048..6 * 2048].fill(0);
    want[4 * 2048..12 * 2048].fill(0);
    want[20 * 2048..28 * 2048].fill(0);
    let files = [vec![(0, 12), (20, 10)], vec![(12, 8)]];
    let extents = HdExtent::of_split_files(&files);
    let mut dec = hd_reader(enc, no_fault()).with_hd_extents(Arc::from(extents));
    for (at, n) in [(0, 12), (20, 10)] {
        let got = hd_read(&mut dec, at, n).unwrap();
        assert!(
            got == packs(&want, at as usize, usize::from(n)),
            "read at {at}"
        );
    }
    assert_eq!(dec.blanked_bytes(), 14 * 2048);
}

// One pack that does not open is damage, and so are several beside one that does: the CPI holds.
#[test]
fn damaged_packs_do_not_condemn_the_hd_video_beside_them() {
    for (audio, bad) in [(13..14, 13..14), (13..16, 13..15)] {
        let (mut want, mut enc) = hd_av_clip(20, &[0], |i| audio.contains(&i));
        enc[8 * 2048..10 * 2048].fill(0);
        want[8 * 2048..10 * 2048].fill(0);
        for i in bad.clone() {
            enc[i * 2048 + 1800] ^= 1;
            want[i * 2048..(i + 1) * 2048].fill(0);
        }
        let mut dec = hd_reader(enc, no_fault());
        assert!(hd_read(&mut dec, 0, 20).unwrap() == want, "{bad:?}");
        assert_eq!(dec.blanked_bytes(), bad.len() as u64 * 2048);
    }
}

// Where no pack after a hole can be checked, nothing is blanked on suspicion.
#[test]
fn hd_video_nothing_can_check_after_a_hole_is_kept() {
    let (mut want, mut enc) = hd_av_clip(20, &[0], |_| false);
    enc[8 * 2048..10 * 2048].fill(0);
    want[8 * 2048..10 * 2048].fill(0);
    let mut dec = hd_reader(enc, no_fault());
    assert!(hd_read(&mut dec, 0, 20).unwrap() == want);
    assert_eq!(dec.blanked_units(), 0);
}

// The files the packs of `an_hd_look_back_stays_in_its_file` belong to: a whole one, and two
// whose extents alternate.
fn hd_alternating(enc: Vec<u8>, fault: HdFault) -> DecryptingSectorSource<HdSource> {
    let files = [
        vec![(0, 2)],
        vec![(2, 4), (12, 2), (22, 6)],
        vec![(6, 6), (14, 8)],
    ];
    hd_reader(enc, fault).with_hd_extents(Arc::from(HdExtent::of_split_files(&files)))
}

// A look-back goes from extent to extent of its own file, also when it goes on after a bad
// sector at an extent's edge, and ends at the file's first sector.
#[test]
fn an_hd_look_back_stays_in_its_file() {
    // One NV_PCK leads each file, each with its own CPI; the second file holds video only.
    let lay = |x: &[u8], f: &[u8], g: &[u8]| {
        [
            packs(x, 0, 2),
            packs(f, 1, 4),
            packs(g, 3, 6),
            packs(f, 5, 2),
            packs(g, 9, 8),
            packs(f, 7, 6),
        ]
        .concat()
    };
    let (x, f, g) = (
        hd_clip(2, &[0]),
        hd_av_clip(13, &[1], |_| false),
        hd_clip(17, &[3]),
    );
    let (plain, enc) = (lay(&x.0, &f.0, &g.0), lay(&x.1, &f.1, &g.1));
    let mut in_order = hd_alternating(enc.clone(), no_fault());
    for at in 0..28 {
        let want = packs(&plain, at as usize, 1);
        assert!(hd_read(&mut in_order, at, 1).unwrap() == want, "{at}");
        let mut alone = hd_alternating(enc.clone(), no_fault());
        assert!(hd_read(&mut alone, at, 1).unwrap() == want, "{at} alone");
        assert_eq!(alone.blanked_units(), 0);
    }
    assert_eq!(in_order.blanked_units(), 0);

    let mut headless = enc.clone();
    headless[2 * 2048..3 * 2048].fill(0);
    let bad: HdFault = Box::new(|lba, n, _| covers(lba, n, 12).then(|| bad_sector(12)));
    for mut dec in [
        hd_alternating(enc, bad),
        hd_alternating(headless, no_fault()),
    ] {
        let got = hd_read(&mut dec, 22, 1).unwrap();
        assert!(got.iter().all(|&b| b == 0), "no NV_PCK of its own file");
        assert_eq!(dec.blanked_bytes(), 2048);
    }
}

// The read at 12 of this clip judges the packs after its hole by reading on from 18.
fn hd_clip_judged_ahead() -> (Vec<u8>, Vec<u8>) {
    let (plain, mut enc) = hd_av_clip(30, &[0, 10, 20], |i| matches!(i, 18 | 19));
    enc[8 * 2048..12 * 2048].fill(0);
    (plain, enc)
}

// A Stop or a dead source in the forward read that judges the packs after a hole ends the
// read; it does not keep them.
#[test]
fn a_stop_or_a_dead_source_after_an_hd_hole_ends_the_read() {
    let (_, enc) = hd_clip_judged_ahead();
    let ends: [fn() -> crate::error::Error; 3] = [
        || crate::error::Error::Halted,
        || crate::error::Error::SourceTerminated,
        bus_fault,
    ];
    for end in ends {
        // The second read of 12 is the probe of a dead bus.
        let fault: HdFault =
            Box::new(move |lba, _, before| (lba >= 18 || (lba == 12 && before > 0)).then(end));
        let mut dec = hd_reader(enc.clone(), fault);
        let r = hd_read(&mut dec, 12, 6);
        assert_eq!(r.map_err(|e| e.code()), Err(end().code()));
        assert_eq!(dec.blanked_units(), 0, "nothing is counted as damage");
    }
}

// A bad sector in that forward read leaves nothing to judge by: the read succeeds and no pack
// is blanked on suspicion.
#[test]
fn a_bad_sector_after_an_hd_hole_keeps_the_packs() {
    let (_, enc) = hd_clip_judged_ahead();
    let fault: HdFault = Box::new(|lba, n, _| covers(lba, n, 18).then(|| bad_sector(18)));
    let mut dec = hd_reader(enc, fault);
    hd_read(&mut dec, 12, 6).expect("damage never fails the read");
    assert_eq!(dec.blanked_units(), 0);
    assert!(dec.inner().reads.iter().any(|&(lba, _)| lba == 18));
}

// The packs after a hole are judged inside their own extent: what follows it belongs to
// another file, under other CPIs.
#[test]
fn an_hd_stretch_stays_in_its_extent() {
    // A file whose first extent ends at 12, then a file that opens with audio under its own CPI.
    let (mut want, mut enc) = hd_av_clip(12, &[0], |_| false);
    enc[8 * 2048..10 * 2048].fill(0);
    want[8 * 2048..10 * 2048].fill(0);
    let (_, next) = hd_clip(12, &[]);
    enc.extend(next);
    let files = [vec![(0, 12), (30, 4)]];
    let mut dec =
        hd_reader(enc, no_fault()).with_hd_extents(Arc::from(HdExtent::of_split_files(&files)));
    assert!(hd_read(&mut dec, 0, 12).unwrap() == want);
    assert_eq!(dec.blanked_units(), 0);
    assert_eq!(dec.inner().reads, [(0, 12)], "nothing past the extent");
}

// A read that fails returns no bytes, so nothing in it was blanked.
#[test]
fn a_failed_read_counts_no_blanked_unit() {
    let mut dec = damaged_file_source_mapped(3, &[0], 2);
    let r = read_units(&mut dec, 0, 3);
    assert!(matches!(r, Err(crate::error::Error::DecryptFailed)));
    assert_eq!(dec.blanked_units(), 0);
}

// A unit that ends one read and starts the next (widened onto the grid) is one unit.
#[test]
fn a_damaged_unit_two_adjacent_reads_share_is_counted_once() {
    let mut dec = damaged_file_source(4, &[1]);
    read_units(&mut dec, 0, 2).unwrap();
    read_units(&mut dec, 1, 2).unwrap();
    assert_eq!(dec.blanked_units(), 1);
}

// A loose file, read through the content-detected stage: one sector at `lba`.
fn read_loose(file: Vec<u8>, lba: u32) -> (Result<usize>, Vec<u8>) {
    let opts = StageOptions {
        raw: false,
        keys: None,
        ctx: Default::default(),
    };
    let src = crate::test_util::MemSource::new(file);
    let mut stage = DecryptingSectorSource::new(src, Keying::detect(opts));
    let mut buf = vec![0u8; 2048];
    let got = stage.read_sectors(lba, 1, &mut buf, false);
    (got, buf)
}

#[test]
fn a_loose_files_stray_scramble_bits_are_left_alone() {
    let (_, mut stray) = crate::css::checkable_sectors(&[0x42; 5], 1, 1);
    stray[0x14] |= 0x10;
    let (got, buf) = read_loose(stray.clone(), 0);
    got.unwrap();
    assert!(buf == stray, "a clear pack must pass untouched");
}

// Behind a head that is no program stream nothing is cracked: the read itself judges the pack.
#[test]
fn a_loose_files_unjudged_scrambled_pack_is_refused() {
    let mut pack: Vec<u8> = (0..2048u32)
        .map(|i| (i as u8).wrapping_mul(7) ^ 0x3C)
        .collect();
    pack[0x14] = 0x10;
    crate::css::dvd_pack_header(&mut pack, 0xE0);
    crate::css::lfsr::scramble_sector(&[0x11, 0x22, 0x33, 0x44, 0x55], &mut pack);
    let head = vec![0x30; 32 * 2048];
    let (got, _) = read_loose([head, pack].concat(), 32);
    let e = got.unwrap_err();
    assert_eq!(e.code(), crate::error::E_CSS_KEY_MISSING);
}

// 40 units of clear TS with 100 bytes cut out of unit 12, zero-padded back to whole sectors.
fn slipped_file() -> Vec<u8> {
    use crate::aacs::content::ALIGNED_UNIT_LEN;
    let mut file = vec![0x11u8; 40 * ALIGNED_UNIT_LEN];
    for p in file.chunks_mut(crate::consts::BD_SOURCE_PACKET_BYTES) {
        p[4] = 0x47;
    }
    let at = 12 * ALIGNED_UNIT_LEN + 50;
    file.drain(at..at + 100);
    file.resize(40 * ALIGNED_UNIT_LEN, 0);
    file
}

// A whole loose file in one read: the result, the bytes and the blanked count.
fn read_whole_loose(file: &[u8]) -> (Result<usize>, Vec<u8>, u64) {
    let opts = StageOptions {
        raw: false,
        keys: None,
        ctx: Default::default(),
    };
    let src = crate::test_util::MemSource::new(file.to_vec());
    let mut stage = DecryptingSectorSource::new(src, Keying::detect(opts));
    let mut buf = vec![0u8; file.len()];
    let got = stage.read_sectors(0, (file.len() / 2048) as u16, &mut buf, false);
    (got, buf, stage.blanked_units())
}

#[test]
fn a_slipped_loose_clear_file_passes_as_read() {
    let file = slipped_file();
    let (got, buf, blanked) = read_whole_loose(&file);
    got.unwrap();
    assert!(buf == file, "the file changed");
    assert_eq!(blanked, 0);
}

// A unit off the grid may show a set CPI flag by chance: it still needs no key.
#[test]
fn a_slipped_unit_that_looks_flagged_is_no_missing_key() {
    let mut file = slipped_file();
    let at = 20 * crate::aacs::content::ALIGNED_UNIT_LEN;
    file[at] |= 0xC0;
    file[at + 4] = 0x47;
    let (got, buf, _) = read_whole_loose(&file);
    got.expect("clear TS needs no key");
    assert!(buf == file, "the file changed");
}

// A 200,000-sector source of zeros, but for the sectors set.
struct SparseSource(std::collections::HashMap<u32, Vec<u8>>);

impl SectorSource for SparseSource {
    fn capacity_sectors(&self) -> u32 {
        200_000
    }

    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let bytes = count as usize * 2048;
        for (i, sector) in buf[..bytes].chunks_mut(2048).enumerate() {
            match self.0.get(&(lba + i as u32)) {
                Some(pack) => sector.copy_from_slice(pack),
                None => sector.fill(0),
            }
        }
        Ok(bytes)
    }
}

// A DVD video pack scrambled under `key`, as `(wire, plain)`; only with `crib` can the key
// be cracked from it.
fn vob_pack(key: &[u8; 5], crib: bool) -> (Vec<u8>, Vec<u8>) {
    let mut plain = vec![0u8; 2048];
    crate::css::dvd_pack_header(&mut plain, 0xE0);
    plain[0x54..0x59].copy_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55]);
    for (i, byte) in plain.iter_mut().enumerate().skip(0x59) {
        *byte = if crib { (i % 4) as u8 } else { (i % 251) as u8 };
    }
    let mut wire = plain.clone();
    crate::css::lfsr::scramble_sector(key, &mut wire);
    assert!(crate::css::scrambled_at(&wire).is_some());
    assert_eq!(crate::css::keyless::crack_title_key(&wire).is_some(), crib);
    (wire, plain)
}

#[test]
fn a_scan_that_found_no_key_is_repeated_past_what_it_tried() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (bare, plain) = vob_pack(&key, false);
    let (crib, _) = vob_pack(&key, true);
    let src = SparseSource(
        [
            (60_000, bare.clone()),
            (150_000, bare.clone()),
            (150_001, crib),
        ]
        .into_iter()
        .collect(),
    );
    let mut reader = crate::whole_disc::prepare_title(
        src,
        &[crate::disc::Extent {
            start_lba: 0,
            sector_count: 200_000,
        }],
        DecryptKeys::None,
        crate::sector::read_stage::ReadPolicy::Image { batch: 64 },
        crate::disc::ContentFormat::DvdPs,
        false,
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    let mut buf = vec![0u8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    assert!(buf == bare, "no key is in reach: passed as it is");
    reader.read_sectors(150_000, 1, &mut buf, false).unwrap();
    assert!(buf == plain, "the next scan finds the key");
}

#[test]
fn a_slip_inside_a_stale_flagged_unit_keeps_its_payload() {
    use crate::aacs::content::ALIGNED_UNIT_LEN;
    const PKT: usize = crate::consts::BD_SOURCE_PACKET_BYTES;
    let mut file = vec![0xFFu8; 40 * ALIGNED_UNIT_LEN];
    for p in file.chunks_mut(PKT) {
        p[0] = 0xD1;
        p[4] = 0x47;
    }
    let at = 5 * ALIGNED_UNIT_LEN + 20 * PKT + 50;
    file.splice(at..at, [0xFF; 3]);
    file.truncate(40 * ALIGNED_UNIT_LEN);
    let (got, buf, _) = read_whole_loose(&file);
    got.unwrap();
    // The stale flag goes where a header is in place: units 0..5 whole, and unit 5 up to the
    // slip.
    let mut want = file.clone();
    for p in want[..5 * ALIGNED_UNIT_LEN + 21 * PKT].chunks_mut(PKT) {
        p[0] &= 0x3F;
    }
    let changed = (0..want.len()).find(|&i| buf[i] != want[i]);
    assert_eq!(changed, None, "first byte that differs");
}

#[test]
fn the_short_tail_of_a_slipped_file_is_not_blanked() {
    use crate::aacs::content::ALIGNED_UNIT_LEN;
    // In the middle of the file, and past the middle of its last whole unit.
    for at in [
        12 * ALIGNED_UNIT_LEN + 50,
        39 * ALIGNED_UNIT_LEN + 20 * 192 + 50,
    ] {
        let mut file = vec![0xFFu8; 40 * ALIGNED_UNIT_LEN];
        for p in file.chunks_mut(crate::consts::BD_SOURCE_PACKET_BYTES) {
            p[0] = 0x11;
            p[4] = 0x47;
        }
        file.splice(at..at, [0xFF; 100]);
        file.resize(121 * 2048, 0);

        let (got, buf, blanked) = read_whole_loose(&file);
        got.unwrap();
        assert!(buf == file, "read whole: the file changed");
        assert_eq!(blanked, 0);

        // The tail in a read of its own, after one that ended off the grid.
        let opts = StageOptions {
            raw: false,
            keys: None,
            ctx: Default::default(),
        };
        let src = crate::test_util::MemSource::new(file.clone());
        let mut stage = DecryptingSectorSource::new(src, Keying::detect(opts));
        let mut buf = vec![0u8; file.len()];
        let (head, tail) = buf.split_at_mut(120 * 2048);
        stage.read_sectors(0, 120, head, false).unwrap();
        stage.read_sectors(120, 1, tail, false).unwrap();
        assert!(buf == file, "read apart: the file changed");
        assert_eq!(stage.blanked_units(), 0);
    }
}

#[test]
fn packs_of_a_hidden_vob_no_key_opens_are_blanked_and_counted() {
    use crate::udf::fixture::{DirSpec, MemDisc, PART_START, build_udf_skeleton, file, lay_dir};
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
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(
        &mut disc,
        &DirSpec {
            name: String::new(),
            icb_lba: 10,
            dir_data_lba: 20,
            files,
            subdirs: vec![],
        },
    );
    // The list's second sector is lost: the VOBs it names get no group.
    disc.put_bytes(PART_START + 21, &[0; 2048]);
    let at = PART_START + 50_000;
    let wire = crate::css::checkable_sectors(&[0x13, 0x9D, 0x51, 0x6A, 0x2C], 1, 1).0;
    disc.put_bytes(at, &wire);
    let d = crate::Disc {
        volume_id: String::new(),
        meta_title: None,
        format: crate::DiscFormat::Dvd,
        capacity_sectors: at + 10,
        capacity_bytes: u64::from(at + 10) * 2048,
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
    let keys = DecryptKeys::Css {
        title_key: [0x42, 0x13, 0x37, 0xBE, 0xEF],
    };
    let mut reader = DecryptingSectorSource::new(disc, keys)
        .with_disc_css(&d, None)
        .unwrap();
    let mut buf = vec![0u8; 2048];
    reader.read_sectors(at, 1, &mut buf, false).unwrap();
    assert!(buf == [0; 2048], "no key may garble it");
    assert_eq!(reader.blanked_units(), 1);
    assert_eq!(reader.blanked_bytes(), 2048);
}

// A title read over the whole 200,000-sector DVD extent of `src`.
fn dvd_title_reader(src: SparseSource) -> crate::whole_disc::PreparedReader<SparseSource> {
    crate::whole_disc::prepare_title(
        src,
        &[crate::disc::Extent {
            start_lba: 0,
            sector_count: 200_000,
        }],
        DecryptKeys::None,
        crate::sector::read_stage::ReadPolicy::Image { batch: 64 },
        crate::disc::ContentFormat::DvdPs,
        false,
        &crate::ctx::Ctx::default(),
    )
    .unwrap()
}

#[test]
fn an_unjudged_pack_among_ciphertext_is_blanked() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (bare, _) = vob_pack(&key, false);
    let sealed = crate::css::checkable_sectors(&key, 8, 1).0;
    let mut sectors: std::collections::HashMap<u32, Vec<u8>> = (60_010..)
        .zip(sealed.chunks(2048).map(<[u8]>::to_vec))
        .collect();
    sectors.insert(60_000, bare);
    let mut reader = dvd_title_reader(SparseSource(sectors));
    let mut buf = vec![0xAAu8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "no key opens it: blanked");
    assert_eq!(reader.blanked_units(), 1);
}

#[test]
fn a_damaged_pack_does_not_cost_the_packs_after_it_their_key() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (bare, plain) = vob_pack(&key, false);
    let (crib, _) = vob_pack(&key, true);
    // Under another key: it fails its checks under `key`, as a damaged pack does.
    let damaged = crate::css::checkable_sectors(&[0x42; 5], 1, 1).0;
    let src = SparseSource([(60_000, damaged), (60_001, bare), (60_002, crib)].into());
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0xAAu8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "no key opens it: blanked");
    reader.read_sectors(60_001, 1, &mut buf, false).unwrap();
    assert!(buf == plain, "the scan already found its key");
}

#[test]
fn unjudged_packs_beside_a_failing_one_are_counted() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (bare, _) = vob_pack(&key, false);
    let sealed = crate::css::checkable_sectors(&key, 1, 1).0;
    let pack = |lba| {
        if lba == 60_000 {
            sealed.clone()
        } else {
            bare.clone()
        }
    };
    let src = SparseSource((60_000..60_004).map(|lba| (lba, pack(lba))).collect());
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0xAAu8; 4 * 2048];
    reader.read_sectors(60_000, 4, &mut buf, false).unwrap();
    assert!(
        buf[..2048].iter().all(|&b| b == 0),
        "shown to be ciphertext: blanked"
    );
    assert!(
        buf[2048..] == bare.repeat(3)[..],
        "not proven: left as they are"
    );
    assert_eq!(reader.blanked_units(), 2, "four packs");
}

#[test]
fn a_lone_failing_pack_does_not_end_the_title() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let sealed = crate::css::checkable_sectors(&key, 1, 1).0;
    let mut reader = dvd_title_reader(SparseSource([(60_000, sealed)].into_iter().collect()));
    let mut buf = vec![0xAAu8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "no key opens it: blanked");
    assert_eq!(reader.blanked_units(), 1);
}

#[test]
fn a_scan_starts_at_the_first_sector_the_last_one_did_not_try() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (bare, plain) = vob_pack(&key, false);
    let (crib, _) = vob_pack(&key, true);
    let src = SparseSource(
        [
            (60_000, bare.clone()),
            (110_000, bare.clone()),
            (110_001, crib),
        ]
        .into_iter()
        .collect(),
    );
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0u8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    assert!(buf == bare, "no key is in reach: passed as it is");
    reader.read_sectors(110_000, 1, &mut buf, false).unwrap();
    assert!(buf == plain, "the next scan finds the key");
}

// 5000 sectors of zeros; the first read presses Stop.
struct StopsAtFirstRead {
    halt: crate::halt::Halt,
    reads: u32,
}

impl SectorSource for StopsAtFirstRead {
    fn capacity_sectors(&self) -> u32 {
        5000
    }

    fn read_sectors(&mut self, _: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        self.reads += 1;
        self.halt.cancel();
        let bytes = count as usize * 2048;
        buf[..bytes].fill(0);
        Ok(bytes)
    }
}

#[test]
fn a_stop_ends_the_search_for_a_loose_files_head() {
    let halt = crate::halt::Halt::new();
    let opts = StageOptions {
        raw: false,
        keys: None,
        ctx: crate::ctx::Ctx::new(halt.clone()),
    };
    let src = StopsAtFirstRead { halt, reads: 0 };
    let mut stage = DecryptingSectorSource::new(src, Keying::detect(opts));
    let mut buf = vec![0u8; 2048];
    let got = stage.read_sectors(0, 1, &mut buf, false);
    assert!(matches!(got, Err(crate::error::Error::Halted)), "{got:?}");
    let reads = stage.inner().reads;
    assert!(reads <= 2, "{reads} reads after a Stop");
}

#[test]
fn packs_nothing_judges_stay_as_they_are() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (bare, _) = vob_pack(&key, false);
    let src = SparseSource((60_000..60_004).map(|lba| (lba, bare.clone())).collect());
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0u8; 4 * 2048];
    reader.read_sectors(60_000, 4, &mut buf, false).unwrap();
    assert!(buf == bare.repeat(4), "nothing shows they are scrambled");
    assert_eq!(reader.blanked_units(), 0);
}

// Stray bits on a clear pack give the key found further on nothing to open.
#[test]
fn a_clear_pack_with_stray_bits_does_not_take_the_key_ahead() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let damaged = crate::css::checkable_sectors(&[0x42; 5], 1, 1).0;
    let mut stray = crate::css::checkable_sectors(&key, 1, 1).1;
    stray[0x14] |= 0x10;
    let (crib, _) = vob_pack(&key, true);
    let src = SparseSource([(60_000, damaged), (61_000, stray.clone()), (90_000, crib)].into());
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0xAAu8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    reader.read_sectors(61_000, 1, &mut buf, false).unwrap();
    assert!(buf == stray, "a clear pack must not be descrambled");
    assert_eq!(reader.blanked_units(), 1);
}

#[test]
fn a_damaged_read_does_not_end_a_title_whose_key_is_found() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let damaged = crate::css::checkable_sectors(&[0x42; 5], 5, 1).0;
    let (bare, plain) = vob_pack(&key, false);
    let (crib, _) = vob_pack(&key, true);
    let mut sectors: std::collections::HashMap<u32, Vec<u8>> = (60_000..)
        .zip(damaged.chunks(2048).map(<[u8]>::to_vec))
        .collect();
    sectors.insert(60_005, bare.clone());
    sectors.insert(60_006, bare);
    sectors.insert(60_007, crib);
    let mut reader = dvd_title_reader(SparseSource(sectors));
    let mut buf = vec![0xAAu8; 6 * 2048];
    reader.read_sectors(60_000, 6, &mut buf, false).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "no key opens them: blanked");
    assert_eq!(reader.blanked_bytes(), 6 * 2048);
    reader
        .read_sectors(60_006, 1, &mut buf[..2048], false)
        .unwrap();
    assert!(buf[..2048] == plain, "the key found opens the packs after");
}

#[test]
fn packs_a_dvd_titles_key_does_not_open_are_blanked_and_counted() {
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (crib, crib_plain) = vob_pack(&key, true);
    let (bare, bare_plain) = vob_pack(&key, false);
    let foreign = crate::css::checkable_sectors(&[0x42; 5], 2, 1).0;
    let src = SparseSource(
        [
            (60_000, crib),
            (60_001, foreign[..2048].to_vec()),
            (60_002, bare),
            (61_000, foreign[2048..].to_vec()),
        ]
        .into(),
    );
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0xAAu8; 3 * 2048];
    reader.read_sectors(60_000, 3, &mut buf, false).unwrap();
    let want = [crib_plain, vec![0u8; 2048], bare_plain].concat();
    assert!(buf == want, "the foreign video pack is blanked");
    assert_eq!(reader.blanked_bytes(), 2048);
    let mut buf = vec![0xAAu8; 2048];
    reader.read_sectors(61_000, 1, &mut buf, false).unwrap();
    assert!(
        buf.iter().all(|&b| b == 0),
        "the foreign audio pack is blanked"
    );
    assert_eq!(reader.blanked_bytes(), 4096);
}

// The key changes inside one read: the pack ahead of the one that shows it opens too.
#[test]
fn a_pack_ahead_of_a_key_change_opens_with_the_new_key() {
    let (old, new) = ([0x07, 0x5A, 0xC3, 0x10, 0x88], [0x42; 5]);
    let (first, _) = vob_pack(&old, true);
    let (ahead, ahead_plain) = crate::css::checkable_sectors(&new, 1, 1);
    let (crib, crib_plain) = vob_pack(&new, true);
    let src = SparseSource([(60_000, first), (61_000, ahead), (61_001, crib)].into());
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0xAAu8; 2048];
    reader.read_sectors(60_000, 1, &mut buf, false).unwrap();
    let mut buf = vec![0xAAu8; 2 * 2048];
    reader.read_sectors(61_000, 2, &mut buf, false).unwrap();
    assert!(buf == [ahead_plain, crib_plain].concat());
    assert_eq!(reader.blanked_bytes(), 0);
}

#[test]
fn a_dvd_titles_key_leaves_clear_and_odd_packs_alone() {
    use crate::css::checkable_sectors;
    use crate::css::lfsr::scramble_sector;
    let key = [0x07, 0x5A, 0xC3, 0x10, 0x88];
    let (crib, crib_plain) = vob_pack(&key, true);
    // Clear, under stray scramble bits.
    let mut stray = checkable_sectors(&key, 1, 1).1;
    stray[0x14] |= 0x10;
    let odd = checkable_sectors(&key, 2, 3).1;
    // An AC-3 pack whose first-access-unit pointer is wrong.
    let mut pointer = odd[2048..].to_vec();
    pointer[0x1A] = 0xE0;
    // A video pack with zeros where the packet after its PES should start.
    let mut tail = odd[..2048].to_vec();
    tail[0x700..].fill(0);
    // A DTS pack whose only sync word lies in the clear bytes, ahead of where the pointer says.
    let mut dts = checkable_sectors(&key, 2, 5).1[2048..].to_vec();
    dts[0x17] = 0x88;
    dts[0x40..0x44].copy_from_slice(&[0x7F, 0xFE, 0x80, 0x01]);
    dts[0x300..0x302].copy_from_slice(&[0x55, 0x55]);
    let scrambled = |plain: &[u8]| {
        let mut wire = plain.to_vec();
        scramble_sector(&key, &mut wire);
        wire
    };
    let foreign = vob_pack(&[0x42; 5], false).0;
    let src = SparseSource(
        [
            (60_000, crib),
            (60_001, stray.clone()),
            (60_002, scrambled(&pointer)),
            (60_003, scrambled(&tail)),
            (60_004, scrambled(&dts)),
            (60_005, foreign),
        ]
        .into(),
    );
    let mut reader = dvd_title_reader(src);
    let mut buf = vec![0xAAu8; 6 * 2048];
    reader.read_sectors(60_000, 6, &mut buf, false).unwrap();
    assert!(packs(&buf, 0, 1) == crib_plain);
    assert!(
        packs(&buf, 1, 1) == stray,
        "a clear pack passes as it was read"
    );
    assert!(packs(&buf, 2, 1) == pointer, "wrong pointer");
    assert!(packs(&buf, 3, 1) == tail, "zero tail");
    assert!(packs(&buf, 4, 1) == dts, "sync word ahead of the pointer");
    assert!(
        packs(&buf, 5, 1).iter().any(|&b| b != 0),
        "nothing judges it"
    );
    assert_eq!(reader.blanked_bytes(), 0);
}

#[test]
fn a_damaged_nv_pck_counts_as_a_hole() {
    type Damage = fn(&mut [u8]);
    let damages: [Damage; 3] = [|p| p.fill(0xA5), |p| p[0] ^= 0xFF, |p| p[14] ^= 1];
    for damage in damages {
        let (plain, mut enc) = hd_av_clip(30, &[0, 10, 20], |i| matches!(i, 13 | 16));
        damage(&mut enc[10 * 2048..11 * 2048]);
        let mut want = plain;
        want[10 * 2048..11 * 2048].copy_from_slice(packs(&enc, 10, 1));
        want[11 * 2048..20 * 2048].fill(0);
        let mut dec = hd_reader(enc.clone(), no_fault());
        assert!(hd_read(&mut dec, 0, 30).unwrap() == want);
        assert_eq!(dec.blanked_bytes(), 9 * 2048);
        let mut dec = hd_reader(enc, no_fault());
        let got = hd_read(&mut dec, 12, 6).unwrap();
        assert!(got.iter().all(|&b| b == 0), "found by the look-back");
        assert_eq!(dec.blanked_bytes(), 6 * 2048);
    }
}

#[test]
fn hd_packs_kept_without_a_verdict_are_named_in_the_log() {
    let (_, enc) = hd_clip_judged_ahead();
    let fault: HdFault = Box::new(|lba, n, _| covers(lba, n, 18).then(|| bad_sector(18)));
    let mut dec = hd_reader(enc, fault);
    let (r, events) = crate::testlog::capture(|| hd_read(&mut dec, 12, 6));
    r.expect("damage never fails the read");
    let warns = events
        .iter()
        .filter(|e| {
            e.level == tracing::Level::WARN
                && e.target == "freemkv::decrypt"
                && e.field("failed").is_some()
        })
        .count();
    assert_eq!(warns, 1, "{events:?}");
    assert_eq!(dec.blanked_units(), 0);
}

#[test]
fn a_loose_hd_dvd_file_without_a_key_is_no_css_file() {
    let opts = StageOptions {
        raw: false,
        keys: None,
        ctx: Default::default(),
    };
    let src = crate::test_util::MemSource::new(hd_clip(64, &[0]).1);
    let mut stage = DecryptingSectorSource::new(src, Keying::detect(opts));
    let mut buf = vec![0u8; 2048];
    for _ in 0..2 {
        let e = stage.read_sectors(0, 1, &mut buf, false).unwrap_err();
        assert_eq!(e.code(), crate::error::E_NO_DISC_KEY);
    }
    // Too few packs for the crack to judge.
    let (got, _) = read_loose(hd_av_clip(4, &[0], |_| false).1, 1);
    assert_eq!(got.unwrap_err().code(), crate::error::E_NO_DISC_KEY);
}

// An MPEG-PS title read with no key.
fn keyless_hd_reader(data: Vec<u8>) -> DecryptingSectorSource<HdSource> {
    let src = HdSource {
        data,
        fault: no_fault(),
        reads: Vec::new(),
    };
    let mut dec = DecryptingSectorSource::new(src, DecryptKeys::None);
    dec.refuse_aacs_packs();
    dec
}

#[test]
fn ciphertext_read_a_sector_at_a_time_is_refused_without_a_key() {
    let mut dec = keyless_hd_reader(hd_clip(9, &[0]).1);
    for lba in 1..4 {
        let got = hd_read(&mut dec, lba, 1).unwrap();
        assert!(got.iter().all(|&b| b == 0), "sector {lba} is blanked");
    }
    assert_eq!(dec.blanked_bytes(), 3 * 2048);
    let e = hd_read(&mut dec, 4, 1).unwrap_err();
    assert_eq!(e.code(), crate::error::E_NO_DISC_KEY);
}

// An NV_PCK is never encrypted, so it does not break a run of ciphertext.
#[test]
fn a_navigation_pack_does_not_restart_the_run_of_ciphertext() {
    let mut dec = keyless_hd_reader(hd_clip(9, &[0, 3, 6]).1);
    for lba in [1, 2, 3, 4] {
        hd_read(&mut dec, lba, 1).unwrap();
    }
    assert_eq!(dec.blanked_bytes(), 3 * 2048);
    let e = hd_read(&mut dec, 5, 1).unwrap_err();
    assert_eq!(e.code(), crate::error::E_NO_DISC_KEY);
}

#[test]
fn lone_bad_packs_of_a_clear_hd_title_are_blanked_not_refused() {
    let (plain, enc) = hd_clip(10, &[0]);
    let mut data = plain.clone();
    let mut want = plain;
    for i in [2, 4, 6, 8] {
        data[i * 2048..(i + 1) * 2048].copy_from_slice(packs(&enc, i, 1));
        want[i * 2048..(i + 1) * 2048].fill(0);
    }
    let mut dec = keyless_hd_reader(data);
    for lba in 0..10 {
        let got = hd_read(&mut dec, lba, 1).unwrap();
        assert!(got == packs(&want, lba as usize, 1), "sector {lba}");
    }
    assert_eq!(dec.blanked_bytes(), 4 * 2048);
}

// A damaged sector that is a clear pack may have been no NV_PCK: nothing is lost for it.
#[test]
fn a_damaged_clear_sector_costs_no_hd_pack_after_it() {
    let (plain, mut enc) = hd_clip(18, &[0]);
    enc[8 * 2048..9 * 2048].fill(0xA5);
    let mut dec = hd_reader(enc, no_fault());
    let got = hd_read(&mut dec, 0, 18).unwrap();
    assert!(packs(&got, 9, 9) == packs(&plain, 9, 9));
    assert_eq!(dec.blanked_units(), 0);
}

// A video pack nothing can check, among packs proven to be ciphertext, is ciphertext too.
#[test]
fn unjudged_packs_beside_ciphertext_are_lost_too() {
    let data = hd_av_clip(40, &[0], |i| i == 5).1;
    let mut dec = keyless_hd_reader(data.clone());
    let got = hd_read(&mut dec, 0, 40).unwrap();
    assert!(packs(&got, 0, 1) == packs(&data, 0, 1));
    assert!(
        got[2048..].iter().all(|&b| b == 0),
        "packs 1..40 are blanked"
    );
    assert_eq!(dec.blanked_bytes(), 39 * 2048);
}

// Clear packs in the same read say nothing of the marked ones.
#[test]
fn unjudged_packs_beside_ciphertext_are_lost_after_clear_ones_too() {
    let (plain, enc) = hd_av_clip(20, &[10], |i| i < 12);
    let mut data = packs(&plain, 0, 10).to_vec();
    data.extend_from_slice(packs(&enc, 10, 10));
    let mut dec = keyless_hd_reader(data.clone());
    let got = hd_read(&mut dec, 0, 20).unwrap();
    assert!(packs(&got, 0, 11) == packs(&data, 0, 11));
    assert!(packs(&got, 11, 9).iter().all(|&b| b == 0));
    assert_eq!(dec.blanked_bytes(), 9 * 2048);
}

// With nothing proven they pass as they are, and the log says so, once.
#[test]
fn unjudged_packs_alone_pass_and_are_reported_once() {
    let data = hd_av_clip(20, &[0], |_| false).1;
    let mut dec = keyless_hd_reader(data.clone());
    let ((a, b), events) =
        crate::testlog::capture(|| (hd_read(&mut dec, 0, 10), hd_read(&mut dec, 10, 10)));
    assert!(a.unwrap() == packs(&data, 0, 10));
    assert!(b.unwrap() == packs(&data, 10, 10));
    assert_eq!(dec.blanked_bytes(), 0);
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "freemkv::decrypt")
        .count();
    assert_eq!(warns, 1, "{events:?}");
}

#[test]
fn a_plain_pack_with_stray_bits_in_a_hidden_vob_is_kept() {
    use crate::udf::fixture::{DirSpec, MemDisc, PART_START, build_udf_skeleton, file, lay_dir};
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
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(
        &mut disc,
        &DirSpec {
            name: String::new(),
            icb_lba: 10,
            dir_data_lba: 20,
            files,
            subdirs: vec![],
        },
    );
    // The list's second sector is lost: the VOBs it names get no group.
    disc.put_bytes(PART_START + 21, &[0; 2048]);
    let at = PART_START + 50_000;
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let (first, first_plain) = crate::css::checkable_sectors(&key, 8, 1);
    let (mut second, mut want) = crate::css::checkable_sectors(&key, 2, 3);
    let mut stray = crate::css::checkable_sectors(&key, 1, 1).1;
    stray[0x14] |= 0x10;
    second.extend_from_slice(&stray);
    want.extend_from_slice(&stray);
    disc.put_bytes(at, &first);
    disc.put_bytes(at + 8, &second);
    let d = crate::Disc {
        volume_id: String::new(),
        meta_title: None,
        format: crate::DiscFormat::Dvd,
        capacity_sectors: at + 20,
        capacity_bytes: u64::from(at + 20) * 2048,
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
    let keys = DecryptKeys::Css { title_key: key };
    let mut reader = DecryptingSectorSource::new(disc, keys)
        .with_disc_css(&d, None)
        .unwrap();
    let mut buf = vec![0u8; 8 * 2048];
    reader.read_sectors(at, 8, &mut buf, false).unwrap();
    assert!(buf == first_plain, "the key is proven on these");
    let mut buf = vec![0u8; 3 * 2048];
    reader.read_sectors(at + 8, 3, &mut buf, false).unwrap();
    assert!(buf == want, "the plain pack is left as it is");
    assert_eq!(reader.blanked_bytes(), 0);
}

// The head holds no NV_PCK: one further on still names the file an HD DVD's.
#[test]
fn a_loose_hd_dvd_file_is_known_by_a_late_navigation_pack() {
    let stage = |data: Vec<u8>| {
        let opts = StageOptions {
            raw: false,
            keys: None,
            ctx: Default::default(),
        };
        let src = crate::test_util::MemSource::new(data);
        DecryptingSectorSource::new(src, Keying::detect(opts))
    };
    let mut refused = stage(hd_av_clip(64, &[40], |_| true).1);
    let mut buf = vec![0u8; 2048];
    for _ in 0..2 {
        let e = refused.read_sectors(0, 1, &mut buf, false).unwrap_err();
        assert_eq!(e.code(), crate::error::E_NO_DISC_KEY);
    }

    // A clear head, then the NV_PCK and three packs nothing can check.
    let (plain, enc) = hd_av_clip(44, &[40], |i| i < 40);
    let mut data = packs(&plain, 0, 40).to_vec();
    data.extend_from_slice(packs(&enc, 40, 4));
    let mut late = stage(data);
    late.read_sectors(40, 1, &mut buf, false).unwrap();
    let mut buf = vec![0u8; 3 * 2048];
    let e = late.read_sectors(41, 3, &mut buf, false).unwrap_err();
    assert_eq!(e.code(), crate::error::E_NO_DISC_KEY);
}

#[test]
fn a_look_back_does_not_read_a_failed_sector_again() {
    let fault: HdFault = Box::new(|lba, n, _| covers(lba, n, 20).then(|| bad_sector(20)));
    let mut dec = hd_reader(hd_clip(40, &[0]).1, fault);
    hd_read(&mut dec, 0, 20).unwrap();
    assert!(hd_read(&mut dec, 20, 1).is_err());
    // The recovery read of the single sector, as the live walk ends on.
    let mut buf = vec![0u8; 2048];
    dec.set_unit_base(20);
    assert!(dec.read_sectors(20, 1, &mut buf, true).is_err());
    let got = hd_read(&mut dec, 21, 8).unwrap();
    assert!(
        got.iter().all(|&b| b == 0),
        "no CPI is known across the bad sector"
    );
    assert_eq!(dec.blanked_bytes(), 8 * 2048);
    let covering = dec.inner().reads.iter();
    let covering = covering.filter(|&&(l, n)| covers(l, n, 20)).count();
    assert_eq!(covering, 2, "{:?}", dec.inner().reads);
}

// A marked pack that reads as plain shows stale marks: nothing unjudged is lost after it.
#[test]
fn stale_marks_keep_unjudged_packs() {
    let mut data = hd_av_clip(20, &[0], |i| i == 1 || i == 2).0;
    for i in 1..20 {
        data[i * 2048 + 0x14] |= 0x10;
    }
    data[2 * 2048 + 1800] ^= 1;
    let mut dec = keyless_hd_reader(data.clone());
    hd_read(&mut dec, 0, 2).unwrap();
    let got = hd_read(&mut dec, 2, 18).unwrap();
    assert!(packs(&got, 1, 17) == packs(&data, 3, 17));
    assert_eq!(dec.blanked_bytes(), 2048);
}
