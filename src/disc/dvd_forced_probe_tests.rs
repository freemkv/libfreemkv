use super::*;
use crate::disc::SubtitleStream;

// An SPU: header, 4 pixel bytes, a first SP_DCSQ opening with `start` (plus the usual
// SET_COLOR/SET_CONTR/SET_DAREA/SET_DSPXA), then a last, self-pointing STP_DSP SP_DCSQ.
fn spu(start: u8) -> Vec<u8> {
    let mut u = vec![0, 0, 0, 0, 0x11, 0x22, 0x33, 0x44];
    let first = u.len();
    u.extend_from_slice(&[0, 0, 0, 0, start]);
    u.extend_from_slice(&[0x03, 0x01, 0x23, 0x04, 0xFF, 0xF0]);
    u.extend_from_slice(&[0x05, 0, 0, 0x2C, 0, 0, 0x1F, 0x06, 0, 4, 0, 6, CMD_END]);
    let last = u.len();
    u.extend_from_slice(&[0, 0x10, 0, 0, 0x02, CMD_END]);
    u[first + 2..first + 4].copy_from_slice(&(last as u16).to_be_bytes());
    u[last + 2..last + 4].copy_from_slice(&(last as u16).to_be_bytes());
    let len = u.len() as u16;
    u[0..2].copy_from_slice(&len.to_be_bytes());
    u[2..4].copy_from_slice(&(first as u16).to_be_bytes());
    u
}

#[test]
fn spu_start_reads_the_first_display_command() {
    assert_eq!(spu_start(&spu(FSTA_DSP)), Some(SpuStart::Forced));
    assert_eq!(spu_start(&spu(STA_DSP)), Some(SpuStart::Normal));
    // A unit that only stops a display starts none.
    assert_eq!(spu_start(&spu(0x02)), None);
    // Truncated or garbage units do not parse.
    assert_eq!(spu_start(&spu(FSTA_DSP)[..6]), None);
    assert_eq!(spu_start(&[0, 8, 0, 4, 0, 0, 0, 4]), None);
}

#[test]
fn spu_start_skips_a_chg_colcon_parameter_area() {
    let mut u = vec![0, 0, 0, 4, 0, 0, 0, 4];
    // CHG_COLCON: size word 6 (itself + one LN_CTLI end marker), then STA_DSP.
    u.extend_from_slice(&[0x07, 0, 6, 0x0F, 0xFF, 0xFF, 0xFF, STA_DSP, CMD_END]);
    let len = u.len() as u16;
    u[0..2].copy_from_slice(&len.to_be_bytes());
    assert_eq!(spu_start(&u), Some(SpuStart::Normal));
}

#[test]
fn assembler_joins_a_unit_split_across_packets() {
    let unit = spu(FSTA_DSP);
    let mut asm = SpuAssembler::default();
    assert_eq!(asm.push(true, &unit[..10]), None);
    assert_eq!(asm.push(false, &unit[10..]), Some(unit.clone()));
    // A gap drops the open unit; its continuation is not spliced on.
    assert_eq!(asm.push(true, &unit[..10]), None);
    asm.gap();
    assert_eq!(asm.push(false, &unit[10..]), None);
}

// One 2048-byte DVD pack carrying `spu` whole on sub-stream `sub`, padded to the sector.
fn sector(sub: u8, spu: &[u8]) -> Vec<u8> {
    let mut s = vec![0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 1, 0x89, 0xC3, 0xF8];
    let pes_len = (3 + 5 + 1 + spu.len()) as u16;
    s.extend_from_slice(&[0, 0, 1, 0xBD]);
    s.extend_from_slice(&pes_len.to_be_bytes());
    s.extend_from_slice(&[0x81, 0x80, 0x05, 0x21, 0, 1, 0, 1, sub]);
    s.extend_from_slice(spu);
    let pad = (2048 - s.len() - 6) as u16;
    s.extend_from_slice(&[0, 0, 1, 0xBE]);
    s.extend_from_slice(&pad.to_be_bytes());
    s.resize(2048, 0xFF);
    s
}

struct Image(Vec<u8>);
impl SectorSource for Image {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        let at = lba as usize * SECTOR_BYTES;
        let n = (count as usize * SECTOR_BYTES).min(self.0.len().saturating_sub(at));
        buf[..n].copy_from_slice(&self.0[at..at + n]);
        Ok(n)
    }
}

fn vobsub(pid: u16) -> Stream {
    Stream::Subtitle(SubtitleStream {
        pid,
        codec: Codec::DvdSub,
        language: "deu".into(),
        forced: false,
        qualifier: LabelQualifier::None,
        codec_data: None,
    })
}

fn probed(sectors: &[Vec<u8>], pids: &[u16], halt: Option<&crate::halt::Halt>) -> Vec<bool> {
    let mut title = DiscTitle {
        content_format: crate::disc::ContentFormat::DvdPs,
        streams: pids.iter().map(|&p| vobsub(p)).collect(),
        extents: vec![Extent {
            start_lba: 0,
            sector_count: sectors.len() as u32,
        }],
        ..DiscTitle::empty()
    };
    let mut reader = Image(sectors.concat());
    let mut cache = DvdForcedProbeCache::default();
    probe_and_set_forced(&mut reader, &mut title, &mut cache, halt);
    title
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Subtitle(s) => Some(s.forced),
            _ => None,
        })
        .collect()
}

#[test]
fn a_stream_of_only_forced_units_is_forced_and_a_mixed_one_is_not() {
    let sectors = vec![
        sector(0x20, &spu(FSTA_DSP)),
        sector(0x21, &spu(FSTA_DSP)),
        sector(0x20, &spu(FSTA_DSP)),
        sector(0x21, &spu(STA_DSP)),
        sector(0x22, &spu(STA_DSP)),
    ];
    // 0x20 all forced; 0x21 mixes both; 0x22 never forced; 0x23 never seen.
    assert_eq!(
        probed(&sectors, &[0x20, 0x21, 0x22, 0x23], None),
        vec![true, false, false, false]
    );
}

// A title of thousands of small extents (interleaved units) is sampled across its length
// within the budget, not read from its head until the budget runs out.
#[test]
fn many_small_extents_are_sampled_across_the_title() {
    struct Spy(Vec<(u32, u16)>);
    impl SectorSource for Spy {
        fn read_sectors(
            &mut self,
            lba: u32,
            count: u16,
            buf: &mut [u8],
            _recovery: bool,
        ) -> crate::error::Result<usize> {
            self.0.push((lba, count));
            let n = count as usize * SECTOR_BYTES;
            buf[..n].fill(0);
            Ok(n)
        }
    }
    let extents: Vec<Extent> = (0..5000)
        .map(|i| Extent {
            start_lba: i * 200,
            sector_count: 100,
        })
        .collect();
    let mut reader = Spy(Vec::new());
    let (_, _, sampled, read) = read_evidence(
        &mut reader,
        &extents,
        &[0x20],
        None,
        &mut Vec::new(),
        &mut KeySearches::default(),
    );
    assert!(sampled);
    assert!(read <= PROBE_BUDGET_SECTORS, "read {read}");
    let last = reader.0.iter().map(|&(lba, _)| lba).max().unwrap();
    assert!(last >= 4000 * 200, "reads stop at LBA {last}");
}

// A window's title sectors map onto the extents it crosses, in read order.
#[test]
fn title_runs_cross_extent_boundaries() {
    let extents = [
        Extent {
            start_lba: 10,
            sector_count: 5,
        },
        Extent {
            start_lba: 100,
            sector_count: 5,
        },
    ];
    assert_eq!(title_runs(&extents, 3, 4), vec![(10, 13, 2), (100, 100, 2)]);
    assert_eq!(title_runs(&extents, 5, 5), vec![(100, 100, 5)]);
    assert!(title_runs(&extents, 10, 5).is_empty());
}

#[test]
fn a_halted_probe_asserts_nothing() {
    let sectors = vec![sector(0x20, &spu(FSTA_DSP)), sector(0x20, &spu(FSTA_DSP))];
    let halt = crate::halt::Halt::new();
    halt.cancel();
    assert_eq!(probed(&sectors, &[0x20], Some(&halt)), vec![false]);
}

// A reader of zeros that counts the sectors it serves.
#[derive(Default)]
struct CountingZeros(u32);
impl SectorSource for CountingZeros {
    fn read_sectors(
        &mut self,
        _lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        self.0 += u32::from(count);
        let n = usize::from(count) * SECTOR_BYTES;
        buf[..n].fill(0);
        Ok(n)
    }
}

// Probes one title per extent list with one cache: sectors read, and the warnings.
fn probe_titles(lists: &[Vec<(u32, u32)>]) -> (u32, usize) {
    let mut reader = CountingZeros::default();
    let mut cache = DvdForcedProbeCache::default();
    let (_, events) = crate::testlog::capture(|| {
        for list in lists {
            let extents = list.iter().map(|&(start_lba, sector_count)| Extent {
                start_lba,
                sector_count,
            });
            let mut title = DiscTitle {
                content_format: crate::disc::ContentFormat::DvdPs,
                streams: vec![vobsub(0x20)],
                extents: extents.collect(),
                ..DiscTitle::empty()
            };
            probe_and_set_forced(&mut reader, &mut title, &mut cache, None);
        }
    });
    let warns = events.iter().filter(|e| e.level == tracing::Level::WARN);
    (reader.0, warns.count())
}

#[test]
fn decoy_titles_do_not_each_cost_a_full_probe() {
    let lists: Vec<_> = (0..5).map(|i| vec![(0, 2048), (10_000 + i, 1)]).collect();
    assert_eq!(probe_titles(&lists), (3 * 2049, 1));
}

// Forced units at the first `units` sectors, zeros elsewhere; may fail or be stopped.
#[derive(Default)]
struct ForcedUnits {
    units: u32,
    fail_from: Option<u32>,
    halt: Option<crate::halt::Halt>,
    reads: u32,
}
impl SectorSource for ForcedUnits {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        self.reads += 1;
        if let Some(h) = &self.halt {
            h.cancel();
        }
        if self.fail_from.is_some_and(|from| lba >= from) {
            return Err(crate::error::Error::DiscRead {
                sector: u64::from(lba),
                status: None,
                sense: None,
            });
        }
        let n = usize::from(count) * SECTOR_BYTES;
        for (at, out) in (lba..).zip(buf[..n].chunks_mut(SECTOR_BYTES)) {
            if at < self.units {
                out.copy_from_slice(&sector(0x20, &spu(FSTA_DSP)));
            } else {
                out.fill(0);
            }
        }
        Ok(n)
    }
}

// Whether a title of one `sectors`-long extent comes out with its track forced.
fn forced_after(
    reader: &mut ForcedUnits,
    sectors: u32,
    cache: &mut DvdForcedProbeCache,
    halt: Option<&crate::halt::Halt>,
) -> bool {
    let mut title = DiscTitle {
        content_format: crate::disc::ContentFormat::DvdPs,
        streams: vec![vobsub(0x20)],
        extents: vec![Extent {
            start_lba: 0,
            sector_count: sectors,
        }],
        ..DiscTitle::empty()
    };
    probe_and_set_forced(reader, &mut title, cache, halt);
    matches!(&title.streams[0], Stream::Subtitle(s) if s.forced)
}

#[test]
fn one_forced_unit_in_a_sample_is_not_enough() {
    for (units, forced) in [(1, false), (2, true)] {
        let mut reader = ForcedUnits {
            units,
            ..Default::default()
        };
        let mut cache = DvdForcedProbeCache::default();
        let got = forced_after(&mut reader, 200_000, &mut cache, None);
        assert_eq!(got, forced, "{units} units");
    }
}

#[test]
fn a_cut_probe_asserts_nothing_and_is_read_again() {
    for stopped in [false, true] {
        let halt = stopped.then(crate::halt::Halt::new);
        let mut reader = ForcedUnits {
            units: 3,
            fail_from: (!stopped).then_some(1023),
            halt: halt.clone(),
            reads: 0,
        };
        let mut cache = DvdForcedProbeCache::default();
        assert!(!forced_after(&mut reader, 2000, &mut cache, halt.as_ref()));
        let mut healthy = ForcedUnits {
            units: 3,
            ..Default::default()
        };
        assert!(forced_after(&mut healthy, 2000, &mut cache, None));
        assert!(healthy.reads > 0);
    }
}

// A unit with filler ahead of its command sequences, every offset moved on.
fn long_spu(start: u8, filler: impl Fn(usize) -> u8) -> Vec<u8> {
    let mut long = spu(start);
    let last = usize::from(u16::from_be_bytes([long[10], long[11]]));
    long.splice(8..8, (0..200).map(filler));
    for at in [0, 2, 210, last + 202] {
        let moved = u16::from_be_bytes([long[at], long[at + 1]]) + 200;
        long[at..at + 2].copy_from_slice(&moved.to_be_bytes());
    }
    long
}

// A crib pack and two packs of forced units, all CSS ciphertext past byte 0x80.
fn scrambled_sectors() -> Vec<Vec<u8>> {
    let key = [0x42u8, 0x13, 0x37, 0xBE, 0xEF];
    // A pack whose repeating plaintext gives the crack its crib.
    let mut crib = vec![0u8; 2048];
    crib[0x00..0x04].copy_from_slice(&crate::css::PACK_START);
    crib[4] = 0x44;
    crib[0x14] = 0x10;
    crate::css::dvd_pack_header(&mut crib, 0xE0);
    for (i, b) in crib.iter_mut().enumerate().skip(0x59) {
        *b = (0xA0u8 + (i % 8) as u8) ^ 0x5A;
    }
    crib[0x54..0x59].copy_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55]);
    crate::css::lfsr::scramble_sector(&key, &mut crib);

    let long = long_spu(FSTA_DSP, |_| 0x11);
    assert_eq!(spu_start(&long), Some(SpuStart::Forced));
    let mut pack = sector(0x20, &long);
    crate::css::lfsr::scramble_sector(&key, &mut pack);

    vec![crib, pack.clone(), pack]
}

// The units sit in CSS ciphertext, past byte 0x80 of their sectors.
#[test]
fn a_scrambled_title_is_descrambled_for_the_probe() {
    assert_eq!(probed(&scrambled_sectors(), &[0x20], None), vec![true]);
}

#[test]
fn titles_on_their_own_cells_are_all_probed() {
    let lists: Vec<_> = (0..5).map(|i| vec![(i * 2048, 2048)]).collect();
    assert_eq!(probe_titles(&lists), (5 * 2048, 0));
}

#[test]
fn a_track_with_an_undecryptable_pack_is_not_called_forced() {
    // No periodic run ahead of 0x80, so no crib; only the scramble bits are set.
    let mut lost = sector(0x20, &long_spu(STA_DSP, |i| ((i * 37 + 11) % 251) as u8));
    lost[0x14] |= 0x30;
    let sectors = [sector(0x20, &spu(FSTA_DSP)), lost];
    assert_eq!(probed(&sectors, &[0x20], None), vec![false]);
}

#[test]
fn titles_recut_by_a_sector_share_the_repeat_budget() {
    let lists: Vec<_> = (0..5).map(|i| vec![(i, 2048)]).collect();
    assert_eq!(probe_titles(&lists), (3 * 2048, 1));
}

#[test]
fn a_unit_cut_by_another_tracks_undecryptable_pack_counts_as_lost() {
    // No periodic run ahead of 0x80, so no crib; only the scramble bits are set.
    let mut lost = sector(0x21, &long_spu(STA_DSP, |i| ((i * 37 + 11) % 251) as u8));
    lost[0x14] |= 0x30;
    let sectors = [
        sector(0x20, &spu(FSTA_DSP)),
        sector(0x20, &spu(STA_DSP)[..10]),
        lost,
    ];
    assert_eq!(probed(&sectors, &[0x20], None), vec![false]);
}

// An image whose reads of at most 32 sectors, the key search's, fail below LBA `below`.
struct SmallReadsFail {
    image: Image,
    below: u32,
}
impl SectorSource for SmallReadsFail {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        if count <= 32 && lba < self.below {
            return Err(crate::error::Error::DiscRead {
                sector: u64::from(lba),
                status: None,
                sense: None,
            });
        }
        self.image.read_sectors(lba, count, buf, recovery)
    }
}

// Whether a title of these extents comes out with its track forced.
fn forced_over(
    reader: &mut dyn SectorSource,
    list: &[(u32, u32)],
    cache: &mut DvdForcedProbeCache,
) -> bool {
    let mut title = DiscTitle {
        content_format: crate::disc::ContentFormat::DvdPs,
        streams: vec![vobsub(0x20)],
        extents: list
            .iter()
            .map(|&(start_lba, sector_count)| Extent {
                start_lba,
                sector_count,
            })
            .collect(),
        ..DiscTitle::empty()
    };
    probe_and_set_forced(reader, &mut title, cache, None);
    matches!(&title.streams[0], Stream::Subtitle(s) if s.forced)
}

#[test]
fn a_title_whose_key_search_could_not_read_is_probed_again() {
    let mut sectors = scrambled_sectors();
    sectors.resize(64, vec![0u8; 2048]);
    let mut reader = SmallReadsFail {
        image: Image(sectors.concat()),
        below: u32::MAX,
    };
    let mut cache = DvdForcedProbeCache::default();
    assert!(!forced_over(&mut reader, &[(0, 64)], &mut cache));
    reader.below = 0;
    assert!(forced_over(&mut reader, &[(0, 64)], &mut cache));
}

#[test]
fn a_bad_sector_is_not_read_again_for_every_title() {
    let mut reader = ForcedUnits {
        fail_from: Some(0),
        ..Default::default()
    };
    let mut cache = DvdForcedProbeCache::default();
    for i in 0..10 {
        forced_after(&mut reader, 2000 + i, &mut cache, None);
    }
    assert!(reader.reads <= 2, "{} reads", reader.reads);
}

#[test]
fn a_title_whose_own_cells_give_the_key_is_still_probed() {
    let mut sectors = scrambled_sectors();
    sectors.resize(64, vec![0u8; 2048]);
    sectors.extend(scrambled_sectors());
    let mut reader = SmallReadsFail {
        image: Image(sectors.concat()),
        below: 64,
    };
    let mut cache = DvdForcedProbeCache::default();
    forced_over(&mut reader, &[(0, 64)], &mut cache);
    forced_over(&mut reader, &[(0, 63)], &mut cache);
    assert!(forced_over(&mut reader, &[(64, 3), (0, 64)], &mut cache));
}

#[test]
fn a_chg_colcon_shorter_than_its_own_size_does_not_parse() {
    for n in [0u8, 1] {
        let u = [0, 13, 0, 4, 0, 0, 0, 4, 0x07, 0, n, 0x00, CMD_END];
        assert_eq!(spu_start(&u), None, "size {n}");
    }
}

// `pack` at LBA 0, zeros everywhere else.
struct OnePack(Vec<u8>);
impl SectorSource for OnePack {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        let n = count as usize * SECTOR_BYTES;
        buf[..n].fill(0);
        if lba == 0 {
            buf[..SECTOR_BYTES].copy_from_slice(&self.0);
        }
        Ok(n)
    }
}

#[test]
fn a_search_that_found_no_key_is_not_run_again() {
    // No periodic run ahead of 0x80, so no crib; only the scramble bits are set.
    let mut lost = sector(0x20, &long_spu(STA_DSP, |i| ((i * 37 + 11) % 251) as u8));
    lost[0x14] |= 0x30;
    let mut reader = OnePack(lost);
    let mut cache = DvdForcedProbeCache::default();
    let before = crate::css::CRACK_SCANS.with(|n| n.get());
    forced_over(&mut reader, &[(0, 50_000)], &mut cache);
    forced_over(&mut reader, &[(0, 50_000), (60_000, 8)], &mut cache);
    assert_eq!(crate::css::CRACK_SCANS.with(|n| n.get()) - before, 1);
}

// A thin sample of a play-all reads none of the episodes under it.
#[test]
fn episodes_a_play_all_only_sampled_are_probed() {
    let mut lists = vec![vec![(0, 4_000_000)]];
    lists.extend((0..5).map(|i| vec![(100_000 + i * 10_000, 2048)]));
    assert_eq!(probe_titles(&lists), (8 * 16_383 + 5 * 2048, 0));
}
