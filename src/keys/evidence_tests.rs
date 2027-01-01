use super::*;

#[test]
fn sorted_ranges_merge_overlapping_and_touching_runs() {
    assert_eq!(
        sorted_ranges(vec![(20, 30), (1, 5), (5, 9), (8, 12), (40, 41)]),
        vec![(1, 12), (20, 30), (40, 41)]
    );
    assert_eq!(
        sorted_ranges(vec![(1, 10), (2, 3)]),
        vec![(1, 10)],
        "contained run"
    );
    assert_eq!(
        sorted_ranges(vec![(1, 5), (6, 9)]),
        vec![(1, 5), (6, 9)],
        "a gap stays"
    );
    assert!(sorted_ranges(vec![]).is_empty());
}

#[test]
fn in_segment_is_start_inclusive_end_exclusive() {
    let s = [(10, 20), (30, 40)];
    for (lba, want) in [
        (9, false),
        (10, true),
        (19, true),
        (20, false),
        (29, false),
        (30, true),
        (39, true),
        (40, false),
    ] {
        assert_eq!(in_segment(&s, lba), want, "lba {lba}");
    }
    assert!(!in_segment(&[], 5));
}

#[test]
fn fatal_reads_are_a_stop_a_gone_source_or_a_dead_bus() {
    assert!(fatal_read(&Error::Halted));
    assert!(fatal_read(&Error::ScsiError {
        opcode: 0x28,
        status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    }));
    assert!(!fatal_read(&Error::ScsiError {
        opcode: 0x28,
        status: crate::scsi::SCSI_STATUS_CHECK_CONDITION,
        sense: None,
    }));
    assert!(!fatal_read(&Error::IoError {
        source: std::io::Error::from_raw_os_error(5),
    }));
    assert!(!fatal_read(&Error::DiscRead {
        sector: 1,
        status: None,
        sense: None,
    }));
}

struct Short(usize);

impl SectorSource for Short {
    fn read_sectors(&mut self, _: u32, _: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        buf[..self.0].fill(7);
        Ok(self.0)
    }
}

#[test]
fn read_unit_needs_the_whole_unit() {
    let full = crate::aacs::content::ALIGNED_UNIT_LEN;
    let got = read_unit(&mut Short(full), 0).unwrap().unwrap();
    assert_eq!((got.len(), got[full - 1]), (full, 7));
    assert!(read_unit(&mut Short(full - 1), 0).unwrap().is_none());
    assert!(read_unit(&mut Short(0), 0).unwrap().is_none());
}

fn next_rand(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn rand_ranges(state: &mut u64, n: usize, span: u32) -> Vec<(u32, u32)> {
    (0..n)
        .map(|_| {
            let s = (next_rand(state) % span as u64) as u32;
            (s, s + (next_rand(state) % 40) as u32)
        })
        .collect()
}

// The pieces walk's indexed helpers give exactly what the linear forms they replace give:
// subtracting from, and adding to, a `sorted_ranges` set, and the titles a range touches.
#[test]
fn pieces_index_helpers_match_the_linear_forms() {
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    for _ in 0..300 {
        let mut held = rand_ranges(&mut state, 12, 400);
        held.retain(|&(s, e)| e > s);
        let claimed = sorted_ranges(held);
        let mut c = Claimed::default();
        for &(s, e) in &claimed {
            c.add(s, e);
        }
        let s = (next_rand(&mut state) % 400) as u32;
        let n = (next_rand(&mut state) % 120) as u32;
        assert_eq!(
            c.free(s, s + n),
            crate::whole_disc::subtract_ranges(&[(s, n)], &claimed)
        );
        // Both walk by bisection: the sectors themselves settle it.
        let held = |l: &u32| claimed.iter().any(|r| r.0 <= *l && *l < r.1);
        let free: Vec<u32> = (s..s + n).filter(|l| !held(l)).collect();
        let got = c.free(s, s + n).into_iter().flat_map(|(a, b)| a..b);
        assert_eq!(got.collect::<Vec<_>>(), free);
        let mut new = rand_ranges(&mut state, 5, 400);
        new.retain(|&(s, e)| e > s);
        let mut naive = claimed.clone();
        naive.extend(&new);
        for &(s, e) in &new {
            c.add(s, e);
        }
        let got: Vec<(u32, u32)> = c.0.into_iter().collect();
        assert_eq!(got, sorted_ranges(naive));
        let titles: Vec<(usize, u32, u32)> = rand_ranges(&mut state, 150, 4000)
            .into_iter()
            .filter(|&(s, e)| e > s)
            .enumerate()
            .map(|(i, (s, e))| (i % 7, s, e))
            .collect();
        let index = TitleRangeIndex::new(&titles);
        let query = rand_ranges(&mut state, 3, 4000);
        let mut want: Vec<usize> = titles
            .iter()
            .filter(|&&(_, s, e)| query.iter().any(|&(x, y)| x < e && s < y))
            .map(|&(t, _, _)| t)
            .collect();
        want.sort_unstable();
        want.dedup();
        assert_eq!(index.touching(&query), want);
    }
}

/// SG_IO's `ioctl` failing on a live drive is a dead bus (E5000), never an unreadable unit;
/// the same errno from an image file is damage under that unit alone.
#[test]
fn a_failed_ioctl_on_a_drive_is_fatal_and_an_image_read_error_is_not() {
    struct DeadIoctl;
    impl crate::scsi::ScsiTransport for DeadIoctl {
        fn execute(
            &mut self,
            _: &[u8],
            _: crate::scsi::DataDirection,
            _: &mut [u8],
            _: u32,
        ) -> Result<crate::scsi::ScsiResult> {
            Err(Error::IoError {
                source: std::io::Error::from_raw_os_error(5),
            })
        }
    }
    struct BadImage;
    impl SectorSource for BadImage {
        fn capacity_sectors(&self) -> u32 {
            1000
        }
        fn read_sectors(&mut self, _: u32, _: u16, _: &mut [u8], _: bool) -> Result<usize> {
            Err(Error::IoError {
                source: std::io::Error::from_raw_os_error(5),
            })
        }
    }
    let mut drive = crate::drive::Drive::from_transport(Box::new(DeadIoctl));
    let r = read_unit(&mut drive, 30);
    assert!(matches!(r, Err(Error::IoError { .. })), "{r:?}");
    assert_eq!(drive.capacity_sectors(), 0, "what marks a drive as one");
    let mut sampler = Sampler::new(&mut drive);
    assert!(sampler.unit(30).is_err());
    assert_eq!(sampler.stats().faults, 0, "a dead bus is not a soft fault");

    let mut image = BadImage;
    let mut sampler = Sampler::new(&mut image);
    assert!(matches!(sampler.unit(30), Ok(None)));
    assert_eq!(sampler.stats().faults, 1);
}

#[test]
fn a_range_touched_by_many_extents_gives_its_titles_once() {
    let titles: Vec<(usize, u32, u32)> = (0..100).map(|t| (t, 0, 10_000)).collect();
    let query: Vec<(u32, u32)> = (0..1000).map(|i| (i * 2, i * 2 + 1)).collect();
    let got = TitleRangeIndex::new(&titles).touching(&query);
    assert_eq!(got, (0..100).collect::<Vec<_>>());
    assert!(got.capacity() < 10_000, "{} slots held", got.capacity());
}

#[test]
fn a_files_own_overlap_is_one_span() {
    let files = [vec![(1000, 300), (1030, 3)]];
    let pieces = pieces_of(&[], &files, &[], true, None).unwrap();
    assert_eq!(pieces.len(), 1);
    assert_eq!(pieces[0].spans, [(1000, 300, 1000)]);
}

// A crafted disc lists files and titles without end: the links between them stay bounded.
#[test]
fn many_titles_over_many_files_keep_a_bounded_piece_list() {
    let titles: Vec<crate::disc::DiscTitle> = (0..3000u64)
        .map(|t| crate::disc::DiscTitle {
            size_bytes: t,
            extents: vec![Extent {
                start_lba: 0,
                sector_count: 9000,
            }],
            ..crate::disc::DiscTitle::empty()
        })
        .collect();
    let files: Vec<Vec<(u32, u32)>> = (0..3000).map(|i| vec![(i * 3, 3)]).collect();
    let sel: Vec<usize> = (0..3000).collect();
    let pieces = pieces_of(&titles, &files, &sel, true, None).unwrap();
    assert_eq!(pieces.len(), 3000);
    let links: usize = pieces.iter().map(|p| p.titles.len()).sum();
    assert!(links <= (1 << 22) + 3000, "{links} links");
    assert!(
        pieces
            .iter()
            .all(|p| p.rank == 2999 && !p.titles.is_empty())
    );
}

fn steps_in<T>(f: impl FnOnce() -> T) -> (T, u64) {
    crate::keys::STEPS.with(|n| n.set(0));
    let out = f();
    (out, crate::keys::STEPS.with(std::cell::Cell::get))
}

#[test]
fn a_piece_holds_one_slot_per_title() {
    let titles = [crate::disc::DiscTitle {
        extents: (0..5000)
            .map(|i| Extent {
                start_lba: 0,
                sector_count: 3 + i,
            })
            .collect(),
        ..crate::disc::DiscTitle::empty()
    }];
    let pieces = pieces_of(&titles, &[vec![(0, 3)]], &[0], true, None).unwrap();
    assert_eq!(pieces[0].titles, [0]);
    let slots = pieces[0].titles.capacity();
    assert!(slots <= 8, "{slots} slots held");
}

#[test]
fn nested_title_extents_cost_no_scan_per_file() {
    let titles: Vec<crate::disc::DiscTitle> = (0..400u32)
        .map(|t| crate::disc::DiscTitle {
            extents: (0..500)
                .map(|i| Extent {
                    start_lba: i,
                    sector_count: 1_000_000 - t - i,
                })
                .collect(),
            ..crate::disc::DiscTitle::empty()
        })
        .collect();
    let files: Vec<Vec<(u32, u32)>> = (0..100).map(|i| vec![(1000 + i * 3, 3)]).collect();
    let sel: Vec<usize> = (0..400).collect();
    let (pieces, steps) = steps_in(|| pieces_of(&titles, &files, &sel, true, None).unwrap());
    assert!(pieces.iter().all(|p| p.titles.len() == 400));
    assert!(steps > 0 && steps <= 100 * 400 * 20, "{steps} comparisons");
}

#[test]
fn sharing_a_title_is_found_in_one_pass() {
    let piece = |titles: Vec<usize>| Piece {
        spans: Vec::new(),
        titles,
        rank: 0,
    };
    let even = piece((0..3000).map(|i| i * 2).collect());
    let odd = piece((0..3000).map(|i| i * 2 + 1).collect());
    let (shared, steps) = steps_in(|| even.shares_title(&odd));
    assert!(!shared);
    assert!(steps > 0 && steps <= 6000, "{steps} comparisons");
    let mut last = odd.titles.clone();
    last.push(6000);
    let mut also = even.titles.clone();
    also.push(6000);
    assert!(piece(also).shares_title(&piece(last)));
}

// The spans of the one title over `extents`, with no file list.
fn title_spans(extents: &[(u32, u32)], clips: &[(u64, u64)]) -> Vec<UnitSpan> {
    let title = crate::disc::DiscTitle {
        extents: extents
            .iter()
            .map(|&(start_lba, sector_count)| Extent {
                start_lba,
                sector_count,
            })
            .collect(),
        clips: clips
            .iter()
            .map(|&span| crate::disc::Clip {
                marks_on_pes_clock: true,
                feed_span: Some(span),
                clip_id: "00001".into(),
                in_time: 0,
                out_time: 1,
                duration_secs: 1.0,
                source_packets: 0,
            })
            .collect(),
        ..crate::disc::DiscTitle::empty()
    };
    let pieces = pieces_of(&[title], &[], &[0], false, None).unwrap();
    pieces.into_iter().flat_map(|p| p.spans).collect()
}

#[test]
fn title_extents_keep_the_grid_of_the_sectors_before_them() {
    assert_eq!(
        title_spans(&[(1000, 4), (2000, 8)], &[]),
        [(1000, 4, 1000), (2000, 8, 1999)]
    );
    assert_eq!(
        title_spans(&[(1000, 4), (1004, 8)], &[]),
        [(1000, 12, 1000)]
    );
}

#[test]
fn each_clip_starts_a_grid_of_its_own() {
    assert_eq!(
        title_spans(&[(1000, 4), (2000, 8)], &[(0, 8192), (8192, 24576)]),
        [(1000, 4, 1000), (2000, 8, 2000)]
    );
}

#[test]
fn a_range_is_looked_up_in_a_sorted_list() {
    let list: Vec<(u32, u32)> = (0..5000).map(|i| (i * 10, i * 10 + 5)).collect();
    let (hits, steps) = steps_in(|| {
        (0..5000u32)
            .filter(|&i| super::super::overlaps(&list, i * 10 + 5, i * 10 + 10))
            .count()
    });
    assert_eq!(hits, 0);
    assert!(steps > 0 && steps <= 5000 * 16, "{steps} comparisons");
}

// The binary search answers over `sorted_ranges` as a scan of the list it was made from does.
#[test]
fn overlaps_on_a_sorted_list_answers_as_the_list_itself() {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..300 {
        let raw = rand_ranges(&mut state, 12, 400);
        let sorted = sorted_ranges(raw.clone());
        let s = (next_rand(&mut state) % 450) as u32;
        let e = s + 1 + (next_rand(&mut state) % 40) as u32;
        let want = raw.iter().any(|&(x, y)| x < e && s < y);
        assert_eq!(
            super::super::overlaps(&sorted, s, e),
            want,
            "[{s}, {e}) in {raw:?}"
        );
    }
}
