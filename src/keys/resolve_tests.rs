use super::*;

fn ext(start_lba: u32, sector_count: u32) -> Extent {
    Extent {
        start_lba,
        sector_count,
    }
}

#[test]
fn sector_at_walks_extents_and_reports_the_run_left() {
    let e = [ext(100, 10), ext(500, 5)];
    assert_eq!(sector_at(&e, 0), Some((100, 10)));
    assert_eq!(sector_at(&e, 9), Some((109, 1)));
    assert_eq!(
        sector_at(&e, 10),
        Some((500, 5)),
        "first sector of the next extent"
    );
    assert_eq!(sector_at(&e, 14), Some((504, 1)));
    assert_eq!(sector_at(&e, 15), None, "past the end");
    assert_eq!(sector_at(&[], 0), None);
}

#[test]
fn sector_at_refuses_an_lba_beyond_u32() {
    let e = [ext(u32::MAX, 10)];
    assert_eq!(sector_at(&e, 0), Some((u32::MAX, 10)));
    assert_eq!(sector_at(&e, 1), None);
}

// Every unit flagged encrypted.
struct AllEncrypted;

impl SectorSource for AllEncrypted {
    fn capacity_sectors(&self) -> u32 {
        1000
    }
    fn read_sectors(&mut self, _: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let n = count as usize * PACK_LEN;
        buf[..n].fill(0xC0);
        Ok(n)
    }
}

// Sampled ciphertext is bounded over all pieces: units past the budget are not kept, and count
// as unread, so their piece is left to the proof on arrival instead of being taken for clear.
#[test]
fn sampled_ciphertext_stays_within_its_budget() {
    let mut src = AllEncrypted;
    let mut sampler = Sampler::new(&mut src);
    let mut room = 5 * ALIGNED_UNIT_LEN;
    let mut probe = |room: &mut usize| {
        let mut p = Probed::new(Piece::loose_file(60), &[]);
        p.read_until(
            usize::MAX,
            &mut sampler,
            ContentFormat::BdTs,
            &Halt::new(),
            room,
        )
        .unwrap();
        (p.enc.len(), p.faults, p.bad)
    };
    assert_eq!(probe(&mut room), (5, 1, None));
    assert_eq!(room, 0);
    assert_eq!(probe(&mut room), (0, 1, None), "nothing kept, not clear");
}

// The forensic clip's extents come in file order, not in sector order.
#[test]
fn a_clip_listed_out_of_order_is_in_scope() {
    let ev = KeyEvidence {
        scope: KeyScope::WholeDisc,
        media: super::super::MediaId {
            disc_hash: String::new(),
            capacity: 0,
            format: crate::disc::DiscFormat::Uhd,
            vid_fingerprint: None,
        },
        aacs: None,
        pieces: vec![Piece {
            spans: vec![(100, 30, 100)],
            titles: vec![0],
            rank: 0,
        }],
        no_stream_files: false,
        hidden_streams: None,
        main: None,
        container: ContentFormat::BdTs,
        fmts: Some(super::super::fmts::Layout {
            segments: vec![],
            clip: vec![ext(500, 30), ext(100, 30)],
            ranges: vec![],
            unresolved: false,
            holed: false,
        }),
        hd_extents: Vec::new(),
        segments_hidden: false,
    };
    assert!(scope_layout(&ev).0.is_some());
}
