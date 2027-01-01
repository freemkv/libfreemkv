use super::*;
use crate::aacs::types::{HostCert, UnitKey};
use crate::keysource::ResolveCtx;

fn creds_with(n: usize) -> DriveCredentials {
    DriveCredentials {
        host_certs: (0..n)
            .map(|_| HostCert {
                private_key: [0u8; 20],
                certificate: Vec::new(),
                private_key_v2: None,
                certificate_v2: None,
            })
            .collect(),
    }
}

struct TestSource;
impl KeySource for TestSource {
    fn get_unit_keys(&self, _ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
        Ok(Vec::new())
    }
    fn label(&self) -> &'static str {
        "test-source"
    }
}

#[test]
fn forwards_spec_credentials_into_empty_opts() {
    let mut spec = KeySpec {
        credentials: Some(creds_with(2)),
        ..Default::default()
    };
    let opts = forward_key_material(&mut spec, ScanOptions::default());
    // Kills the "drop the forward" mutant.
    assert_eq!(opts.credentials.map(|c| c.host_certs.len()), Some(2));
}

#[test]
fn does_not_clobber_caller_credentials() {
    let mut spec = KeySpec {
        credentials: Some(creds_with(2)),
        ..Default::default()
    };
    let opts = ScanOptions {
        credentials: Some(creds_with(5)),
        ..Default::default()
    };
    let opts = forward_key_material(&mut spec, opts);
    // Kills a mutant that flips `is_none()` → always-overwrite.
    assert_eq!(opts.credentials.map(|c| c.host_certs.len()), Some(5));
    // The unused spec creds stay put.
    assert_eq!(spec.credentials.map(|c| c.host_certs.len()), Some(2));
}

#[test]
fn moves_spec_key_sources_into_empty_opts() {
    let mut spec = KeySpec {
        key_sources: vec![Box::new(TestSource)],
        ..Default::default()
    };
    let opts = forward_key_material(&mut spec, ScanOptions::default());
    assert_eq!(opts.key_sources.len(), 1);
    assert_eq!(opts.key_sources[0].label(), "test-source");
    // Moved, not cloned — the spec is emptied (kills a copy-instead-of-move
    // mutant, and confirms the take()).
    assert!(spec.key_sources.is_empty());
}

#[test]
fn does_not_clobber_caller_key_sources() {
    let mut spec = KeySpec {
        key_sources: vec![Box::new(TestSource)],
        ..Default::default()
    };
    let opts = ScanOptions {
        key_sources: vec![Box::new(TestSource), Box::new(TestSource)],
        ..Default::default()
    };
    let opts = forward_key_material(&mut spec, opts);
    // Kills a mutant that flips `is_empty()` → always-overwrite.
    assert_eq!(opts.key_sources.len(), 2);
    // Caller's non-empty vec means the spec is left untouched.
    assert_eq!(spec.key_sources.len(), 1);
}

#[test]
fn keyspec_default_is_all_empty() {
    let spec = KeySpec::default();
    assert!(spec.keydb_path.is_none());
    assert!(spec.key_url.is_none());
    assert!(spec.key_auth.is_none());
    assert!(spec.credentials.is_none());
    assert!(spec.key_sources.is_empty());
}

/// A minimal keyless AACS `Disc`: `inputs()` returns `Some`. No titles.
fn aacs_disc() -> Disc {
    Disc {
        volume_id: "TEST".into(),
        meta_title: None,
        format: crate::DiscFormat::Uhd,
        capacity_sectors: 0,
        capacity_bytes: 0,
        layers: 1,
        titles: Vec::new(),
        region: crate::disc::DiscRegion::Free,
        aacs: Some(crate::disc::AacsState {
            version: crate::aacs::mkb::AACS_MAJOR_UHD,
            bus_encryption: false,
            bus_encryption_flag: Some(false),
            mkb_version: None,
            disc_hash: "0xabc".into(),
            volume_id: [0u8; 16],
            uk_ro: Vec::<u8>::new().into(),
            mkb: Vec::<u8>::new().into(),
        }),
        css: None,
        encrypted: true,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: crate::ContentFormat::BdTs,
    }
}

// `inputs_with_samples` carries real encrypted units from the main feature, so
// a source's key is validated at disc open (bare `inputs()` has none).
#[test]
fn inputs_with_samples_fills_encrypted_units_from_the_main_title() {
    use crate::disc::{DiscTitle, Extent};
    struct Encrypted;
    impl SectorSource for Encrypted {
        fn read_sectors(&mut self, _l: u32, c: u16, b: &mut [u8], _: bool) -> Result<usize> {
            let n = c as usize * 2048;
            b[..n].fill(0xC0); // CPI-flagged: encrypted
            Ok(n)
        }
    }
    let mut disc = aacs_disc();
    let mut t = DiscTitle::empty();
    t.size_bytes = 1;
    t.extents = vec![Extent {
        start_lba: 3_000,
        sector_count: 3_000,
    }];
    disc.titles = vec![t];
    assert!(disc.inputs().expect("aacs").samples.is_empty());
    let inputs = disc
        .inputs_with_samples(&mut Encrypted, crate::keysource::MIN_SAMPLE_UNITS)
        .expect("aacs");
    assert_eq!(inputs.samples.len(), crate::keysource::MIN_SAMPLE_UNITS);
}

#[test]
fn folder_verdict_keeps_aacs_when_the_first_extent_has_no_complete_unit() {
    use crate::disc::{DiscTitle, Extent};

    struct RejectReads {
        calls: usize,
    }
    impl SectorSource for RejectReads {
        fn read_sectors(&mut self, _: u32, _: u16, _: &mut [u8], _: bool) -> Result<usize> {
            self.calls += 1;
            Err(Error::DeviceNotReady {
                path: "short-folder".into(),
            })
        }
    }

    // An AACS unit needs three sectors; a shorter extent supplies no evidence
    // that the structurally encrypted folder has already been decrypted.
    for sector_count in [0, 1, 2] {
        let mut disc = aacs_disc();
        let mut title = DiscTitle::empty();
        title.size_bytes = u64::from(sector_count) * 2048;
        title.extents = vec![Extent {
            start_lba: 3_000,
            sector_count,
        }];
        disc.titles = vec![title];
        disc.aacs_error = Some(Error::AacsNoHostCert {
            path: "<no host cert>".into(),
        });
        let mut reader = RejectReads { calls: 0 };

        apply_folder_encryption_verdict(&mut reader, &mut disc, None)
            .expect("a short extent must not require a content read");

        assert_eq!(reader.calls, 0, "extent length {sector_count}");
        assert!(disc.encrypted, "extent length {sector_count}");
        assert_eq!(
            disc.aacs.as_ref().expect("keep the AACS state").disc_hash,
            "0xabc"
        );
        assert!(
            matches!(
                disc.aacs_error.as_ref(),
                Some(Error::AacsNoHostCert { path }) if path == "<no host cert>"
            ),
            "keep the AACS error and its path for extent length {sector_count}"
        );
    }
}

// `identify` after the drive has left the session (both `stage_drive_as_reader`
// and `into_drive` permit that ordering) must return `DeviceNotReady`, not
// reach `drive_mut`'s `.expect(...)` and panic. Sibling of scan.
#[test]
fn identify_without_a_drive_is_clean_device_not_ready() {
    let mut session = DiscSession::from_parts_for_test(None, None);
    let err = session
        .identify()
        .expect_err("identify without a drive must error, not panic");
    assert!(
        matches!(err, Error::DeviceNotReady { .. }),
        "expected DeviceNotReady, got {err:?}"
    );
}

// ── DiscSession drive lifecycle: stage / into_reader / into_drive ─────────

/// A transport that tolerates any command (the drive's Drop runs a
/// tray-unlock through it). Returns a benign GOOD status.
struct NoopTransport;
impl crate::scsi::ScsiTransport for NoopTransport {
    fn execute(
        &mut self,
        _cdb: &[u8],
        _direction: crate::scsi::DataDirection,
        _data: &mut [u8],
        _timeout_ms: u32,
    ) -> Result<crate::scsi::ScsiResult> {
        Ok(crate::scsi::ScsiResult {
            status: 0,
            bytes_transferred: 0,
            sense: [0u8; 32],
        })
    }
}

fn session_with_drive() -> DiscSession {
    DiscSession::from_drive_for_test(Drive::from_transport_for_test(Box::new(NoopTransport)))
}

/// `stage_drive_as_reader` stages the drive: `into_reader` hands it out, and the
/// cached `device_path` survives that.
#[test]
fn stage_drive_as_reader_moves_drive_into_reader_slot() {
    let mut session = session_with_drive();
    assert_eq!(session.device_path(), "test");
    session.stage_drive_as_reader();
    // device_path still resolves after the drive is staged.
    assert_eq!(
        session.device_path(),
        "test",
        "device_path is cached and survives staging"
    );
    assert!(
        session.into_reader().is_some(),
        "the drive must be staged as the reader"
    );
}

/// A staged drive left the drive slot: `into_drive` then errors cleanly with
/// `DeviceNotReady` (mutually exclusive with `into_reader`, which holds it).
#[test]
fn into_drive_errors_after_staging_moved_the_drive_out() {
    let mut session = session_with_drive();
    session.stage_drive_as_reader();
    // `Drive` isn't `Debug`, so match on the result rather than `expect_err`.
    assert!(
        matches!(session.into_drive(), Err(Error::DeviceNotReady { .. })),
        "into_drive after staging must error with DeviceNotReady, not return a drive"
    );
}

/// The two consuming exits are mutually exclusive. An UNSTAGED session hands
/// the drive out via `into_drive` (and has no staged reader); a STAGED
/// session hands the reader out via `into_reader` (and has no drive).
#[test]
fn into_drive_and_into_reader_are_mutually_exclusive() {
    // Unstaged: the drive is available; the reader is not.
    let unstaged = session_with_drive();
    assert!(
        unstaged.into_reader().is_none(),
        "an unstaged session has no reader to hand out"
    );
    let unstaged = session_with_drive();
    assert!(
        unstaged.into_drive().is_ok(),
        "an unstaged session hands the drive out"
    );

    // Staged: the reader is available; the drive is not.
    let mut staged = session_with_drive();
    staged.stage_drive_as_reader();
    assert!(
        staged.into_reader().is_some(),
        "a staged session hands the reader out"
    );
}

/// `stage_drive_as_reader` is a no-op when the session holds no drive
/// (already staged or moved out): the reader slot stays empty.
#[test]
fn stage_drive_as_reader_is_noop_without_a_drive() {
    let mut session = DiscSession::from_parts_for_test(None, None);
    session.stage_drive_as_reader();
    assert!(
        session.into_reader().is_none(),
        "staging with no drive leaves the reader slot empty"
    );
}

/// A double stage is idempotent: the first stages the drive, the second changes
/// nothing, and the staged reader remains available.
#[test]
fn stage_drive_as_reader_is_idempotent() {
    let mut session = session_with_drive();
    session.stage_drive_as_reader();
    session.stage_drive_as_reader();
    assert!(
        session.into_reader().is_some(),
        "the reader staged by the first call survives a redundant second call"
    );
}

// Zeros below LBA 9000; from there, units flagged encrypted that show one sync byte each.
struct ClearLeader;
impl SectorSource for ClearLeader {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let len = usize::from(count) * 2048;
        for (sector, chunk) in (lba..).zip(buf[..len].chunks_mut(2048)) {
            if sector < 9_000 {
                chunk.fill(0);
                continue;
            }
            chunk.fill(0xC0);
            let in_unit = (sector - 9_000) % 3;
            if in_unit == 0 {
                chunk[4] = 0x47;
            }
        }
        Ok(len)
    }
}

// A keyless AACS disc whose one title has these `(start LBA, sectors)` extents.
fn disc_with_extents(extents: &[(u32, u32)]) -> Disc {
    let mut title = crate::disc::DiscTitle::empty();
    title.size_bytes = 1;
    title.extents = extents
        .iter()
        .map(|&(start_lba, sector_count)| crate::disc::Extent {
            start_lba,
            sector_count,
        })
        .collect();
    let mut disc = aacs_disc();
    disc.titles = vec![title];
    disc
}

#[test]
fn folder_verdict_sees_encryption_behind_a_clear_leader() {
    let mut disc = disc_with_extents(&[(3_000, 60), (9_000, 900)]);
    apply_folder_encryption_verdict(&mut ClearLeader, &mut disc, None).expect("verdict");
    assert!(disc.encrypted);
}

// `ClearLeader`, but each read past LBA 9000 delivers only its first four units.
struct ShortBody;
impl SectorSource for ShortBody {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        let count = if lba < 9_000 { count } else { count.min(12) };
        ClearLeader.read_sectors(lba, count, buf, r)
    }
}

#[test]
fn folder_verdict_judges_only_the_units_a_short_read_delivered() {
    let mut disc = disc_with_extents(&[(3_000, 60), (9_000, 900)]);
    apply_folder_encryption_verdict(&mut ShortBody, &mut disc, None).expect("verdict");
    assert!(disc.encrypted);
}

// Transfers nothing and says so.
struct Nothing;
impl SectorSource for Nothing {
    fn read_sectors(&mut self, _: u32, _: u16, _: &mut [u8], _: bool) -> Result<usize> {
        Ok(0)
    }
}

#[test]
fn folder_verdict_stands_when_no_unit_was_read() {
    let mut disc = disc_with_extents(&[(3_000, 60), (9_000, 900)]);
    apply_folder_encryption_verdict(&mut Nothing, &mut disc, None).expect("verdict");
    assert!(disc.encrypted);
}

// Clear TS on the unit grid of LBA 1000: a sync byte at 4 of every 192-byte source packet.
struct ClearTs;
impl SectorSource for ClearTs {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let len = usize::from(count) * 2048;
        for (sector, chunk) in (lba..).zip(buf[..len].chunks_mut(2048)) {
            let in_unit = (sector.saturating_sub(1_000) % 3) as usize * 2048;
            for (i, b) in chunk.iter_mut().enumerate() {
                *b = match (in_unit + i) % 192 {
                    0..4 => 0,
                    4 => 0x47,
                    _ => 0xFF,
                };
            }
        }
        Ok(len)
    }
}

#[test]
fn a_clear_title_split_by_the_folder_image_is_still_cleared() {
    let mut disc = disc_with_extents(&[(1_000, 524_287), (525_287, 600_000)]);
    apply_folder_encryption_verdict(&mut ClearTs, &mut disc, None).expect("verdict");
    assert!(!disc.encrypted);
}

#[derive(Clone, Copy)]
enum Kind {
    Clear,
    Encrypted,
    Zero,
    Unreadable,
}

// Ranges of `(start LBA, sectors, kind)`, each on the unit grid of its own start; zeros
// elsewhere. The second field counts the reads.
struct Layout(Vec<(u32, u32, Kind)>, u32);
impl SectorSource for Layout {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        self.1 += 1;
        let len = usize::from(count) * 2048;
        for (sector, chunk) in (lba..).zip(buf[..len].chunks_mut(2048)) {
            let found = self
                .0
                .iter()
                .find(|&&(start, n, _)| sector >= start && sector - start < n);
            let Some(&(start, _, kind)) = found else {
                chunk.fill(0);
                continue;
            };
            let in_unit = ((sector - start) % 3) as usize * 2048;
            match kind {
                Kind::Zero => chunk.fill(0),
                Kind::Unreadable => {
                    return Err(Error::DiscRead {
                        sector: sector.into(),
                        status: Some(2),
                        sense: None,
                    });
                }
                Kind::Clear => {
                    for (i, b) in chunk.iter_mut().enumerate() {
                        *b = match (in_unit + i) % 192 {
                            0..4 => 0,
                            4 => 0x47,
                            _ => 0xFF,
                        };
                    }
                }
                Kind::Encrypted => {
                    chunk.fill(0xC0);
                    if in_unit == 0 {
                        chunk[4] = 0x47;
                    }
                }
            }
        }
        Ok(len)
    }
}

// A keyless AACS disc with one title per `(start LBA, sectors)`, the first the largest.
fn disc_with_titles(titles: &[(u32, u32)]) -> Disc {
    let mut disc = aacs_disc();
    disc.titles = titles
        .iter()
        .zip((1..=titles.len() as u64).rev())
        .map(|(&(start_lba, sector_count), size)| {
            let mut title = crate::disc::DiscTitle::empty();
            title.size_bytes = size;
            title.extents = vec![crate::disc::Extent {
                start_lba,
                sector_count,
            }];
            title
        })
        .collect();
    disc
}

// The verdict on `disc` over `ranges`: whether it still counts as encrypted.
fn verdict(mut disc: Disc, ranges: Vec<(u32, u32, Kind)>) -> bool {
    apply_folder_encryption_verdict(&mut Layout(ranges, 0), &mut disc, None).expect("verdict");
    disc.encrypted
}

#[test]
fn an_unreadable_body_is_not_a_clear_one() {
    for body in [Kind::Unreadable, Kind::Zero] {
        let disc = disc_with_titles(&[(1_000, 900)]);
        assert!(verdict(
            disc,
            vec![(1_000, 24, Kind::Clear), (1_024, 876, body)]
        ));
    }
}

#[test]
fn one_bad_head_unit_does_not_fail_the_scan() {
    let disc = disc_with_titles(&[(1_000, 900)]);
    assert!(!verdict(
        disc,
        vec![
            (1_000, 3, Kind::Clear),
            (1_003, 3, Kind::Unreadable),
            (1_006, 894, Kind::Clear),
        ]
    ));
}

#[test]
fn an_encrypted_second_title_keeps_the_verdict() {
    let disc = disc_with_titles(&[(1_000, 900), (9_000, 300)]);
    assert!(verdict(
        disc,
        vec![(1_000, 900, Kind::Clear), (9_000, 300, Kind::Encrypted)]
    ));
}

#[test]
fn an_unreadable_extra_does_not_ask_for_keys() {
    let disc = disc_with_titles(&[(1_000, 900), (9_000, 300)]);
    assert!(!verdict(
        disc,
        vec![(1_000, 900, Kind::Clear), (9_000, 300, Kind::Unreadable)]
    ));
}

#[test]
fn hundreds_of_titles_cost_a_bounded_number_of_reads() {
    let titles: Vec<(u32, u32)> = (0..600).map(|i| (3_000 + i * 300, 300)).collect();
    let mut disc = disc_with_titles(&titles);
    let mut reader = Layout(vec![(3_000, 600 * 300, Kind::Clear)], 0);
    apply_folder_encryption_verdict(&mut reader, &mut disc, None).expect("verdict");
    assert!(!disc.encrypted);
    assert!(reader.1 <= 8 + 4 + 600, "{} reads", reader.1);
}

// Extents that touch are one run: on its own the second starts one sector off the unit grid.
#[test]
fn a_split_title_is_sampled_on_its_unit_grid() {
    let mut disc = disc_with_extents(&[(1_000, 524_287), (525_287, 600_000)]);
    let ranges = vec![
        (1_000, 524_286, Kind::Clear),
        (525_286, 600_001, Kind::Encrypted),
    ];
    apply_folder_encryption_verdict(&mut Layout(ranges, 0), &mut disc, None).expect("verdict");
    assert!(disc.encrypted);
}

#[test]
fn a_stop_ends_the_folder_probe() {
    let halt = crate::halt::Halt::new();
    halt.cancel();
    let mut disc = disc_with_titles(&[(1_000, 900)]);
    let mut reader = Layout(vec![(1_000, 900, Kind::Clear)], 0);
    let got = apply_folder_encryption_verdict(&mut reader, &mut disc, Some(&halt));
    assert!(matches!(got, Err(Error::Halted)), "{got:?}");
    assert_eq!(reader.1, 0);
}

// A sample point that does not read is passed over, not taken for the end of the title.
#[test]
fn an_encrypted_title_behind_a_bad_point_keeps_the_verdict() {
    let disc = disc_with_titles(&[(1_000, 900), (9_000, 300)]);
    assert!(verdict(
        disc,
        vec![
            (1_000, 900, Kind::Clear),
            (9_000, 120, Kind::Unreadable),
            (9_120, 180, Kind::Encrypted),
        ]
    ));
}

// Give `title` one clip per `(start, end)` feed span, in sectors.
fn set_clips(title: &mut crate::disc::DiscTitle, spans: &[(u64, u64)]) {
    title.clips = spans
        .iter()
        .map(|&(start, end)| crate::disc::Clip {
            marks_on_pes_clock: true,
            feed_span: Some((start * 2048, end * 2048)),
            clip_id: "00001".into(),
            in_time: 0,
            out_time: 1,
            duration_secs: 1.0,
            source_packets: 0,
        })
        .collect();
}

// KS-1: the second clip starts a unit grid of its own, one sector into a unit of the first.
#[test]
fn touching_clips_are_sampled_on_their_own_grids() {
    let mut disc = disc_with_extents(&[(1_000, 301), (1_301, 900)]);
    set_clips(&mut disc.titles[0], &[(0, 301), (301, 1_201)]);
    let ranges = vec![(1_000, 301, Kind::Clear), (1_301, 900, Kind::Encrypted)];
    apply_folder_encryption_verdict(&mut Layout(ranges, 0), &mut disc, None).expect("verdict");
    assert!(disc.encrypted);
}

// Clips of whole units that touch are one run: the title's first sample point is in the first.
#[test]
fn a_title_of_whole_unit_clips_is_sampled_as_one_run() {
    let mut disc = disc_with_extents(&[(1_000, 900)]);
    // The title under test stays the main one.
    disc.titles[0].size_bytes = 2;
    let mut other = disc_with_extents(&[(9_000, 300), (9_300, 702)]).titles[0].clone();
    set_clips(&mut other, &[(0, 300), (300, 1_002)]);
    disc.titles.push(other);
    assert!(verdict(
        disc,
        vec![
            (1_000, 900, Kind::Clear),
            (9_000, 300, Kind::Encrypted),
            (9_300, 702, Kind::Clear),
        ]
    ));
}

// The `field` of the "could not be judged" warning the folder verdict on `disc` logs, with the
// verdict itself "not encrypted".
fn unjudged_part(mut disc: Disc, ranges: Vec<(u32, u32, Kind)>, field: &str) -> Option<String> {
    let (r, events) = crate::testlog::capture(|| {
        apply_folder_encryption_verdict(&mut Layout(ranges, 0), &mut disc, None)
    });
    r.expect("verdict");
    assert!(!disc.encrypted);
    let warn = events.iter().find(|e| {
        e.level == tracing::Level::WARN
            && e.message()
                .starts_with("part of the main title could not be judged")
    })?;
    warn.field(field).map(str::to_string)
}

#[test]
fn an_unjudged_part_of_the_main_title_is_reported() {
    let disc = disc_with_extents(&[(1_000, 900), (9_000, 900)]);
    let ranges = vec![(1_000, 900, Kind::Clear), (9_000, 900, Kind::Unreadable)];
    assert_eq!(
        unjudged_part(disc, ranges, "unjudged").as_deref(),
        Some("1")
    );
}

#[test]
fn main_title_runs_past_the_sampling_limit_are_reported() {
    let extents: Vec<(u32, u32)> = (0..40).map(|i| (3_000 + i * 100, 30)).collect();
    let ranges = extents.iter().map(|&(s, n)| (s, n, Kind::Clear)).collect();
    let disc = disc_with_extents(&extents);
    assert_eq!(
        unjudged_part(disc, ranges, "unsampled").as_deref(),
        Some("8")
    );
}
