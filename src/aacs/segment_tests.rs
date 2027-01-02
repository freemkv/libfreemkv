use super::*;

/// Build a table with the real on-disc layout: 8-byte header + N 16-byte
/// records. `recs` are `(index, start_spn, end_spn)`.
fn build_tbl(recs: &[(u16, u32, u32)]) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&0x0100_0000u32.to_be_bytes()); // type
    v.extend_from_slice(&(recs.len() as u16).to_be_bytes()); // count
    v.extend_from_slice(&(SEGMENT_RECORD_LEN as u16).to_be_bytes()); // record_size
    for &(n, s, e) in recs {
        v.extend_from_slice(&0x0100_0000u32.to_be_bytes()); // marker
        v.extend_from_slice(&n.to_be_bytes());
        v.extend_from_slice(&1u16.to_be_bytes()); // flag
        v.extend_from_slice(&s.to_be_bytes());
        v.extend_from_slice(&e.to_be_bytes());
    }
    v
}

#[test]
fn clip_byte_to_lba_walks_extents() {
    use crate::disc::Extent;
    let extents = vec![
        Extent {
            start_lba: 100,
            sector_count: 10,
        }, // clip bytes [0, 20480)
        Extent {
            start_lba: 500,
            sector_count: 10,
        }, // clip bytes [20480, 40960)
    ];
    assert_eq!(clip_byte_to_lba(&extents, 0), Some(100));
    assert_eq!(clip_byte_to_lba(&extents, 2048), Some(101));
    assert_eq!(clip_byte_to_lba(&extents, 20480), Some(500)); // second extent
    assert_eq!(clip_byte_to_lba(&extents, 22528), Some(501));
    assert_eq!(clip_byte_to_lba(&extents, 40960), None); // past the clip
}

#[test]
fn parses_real_disc_layout() {
    // First three records observed on retail 2.1: the variant
    // field counts 1,2,3,… (it wraps at 32 further into the table — see
    // `index_field_cycles_one_to_thirty_two`), segments are 2560 packets.
    let tbl = build_tbl(&[
        (1, 343680, 346239),
        (2, 695616, 698175),
        (3, 1051840, 1054399),
    ]);
    let segs = parse_individual_segments(&tbl).expect("parse");
    assert_eq!(segs.len(), 3);
    assert_eq!(segs[0].index, 1);
    assert_eq!(segs[1].index, 2);
    assert_eq!(segs[2].index, 3);
    assert_eq!(segs[0].start_spn, 343680);
    assert_eq!(segs[0].end_spn, 346239);
}

#[test]
fn rejects_wrong_record_size() {
    let mut tbl = build_tbl(&[(1, 0, 10)]);
    tbl[6..8].copy_from_slice(&20u16.to_be_bytes()); // record_size != 16
    assert!(parse_individual_segments(&tbl).is_none());
}

#[test]
fn rejects_truncated_and_overrun() {
    assert!(parse_individual_segments(&[0u8; 4]).is_none()); // < header
    let mut tbl = build_tbl(&[(1, 0, 10)]);
    tbl[4..6].copy_from_slice(&99u16.to_be_bytes()); // claims 99 recs, has 1
    assert!(parse_individual_segments(&tbl).is_none());
}

#[test]
fn empty_table_is_empty_not_none() {
    let tbl = build_tbl(&[]);
    assert_eq!(parse_individual_segments(&tbl), Some(Vec::new()));
}

#[test]
fn index_field_cycles_one_to_thirty_two() {
    // Reality on a retail 2.1 disc: field@4 is the index, cycling 1..=32 in file
    // order (NOT a sequential segment id). Reproduce one-and-a-bit cycles.
    let mut recs = Vec::new();
    let mut spn = 1000u32;
    for row in 0..2 {
        for v in 1..=32u16 {
            recs.push((v, spn, spn + 2559));
            spn += 50_000; // ~one segment every ~67 MB
        }
        let _ = row;
    }
    let segs = parse_individual_segments(&build_tbl(&recs)).unwrap();
    assert_eq!(segs.len(), 64);
    assert_eq!(segs[31].index, 32); // end of first cycle
    assert_eq!(segs[32].index, 1); // wraps, does not become 33
    assert!(segs.iter().all(|s| (1..=32).contains(&s.index)));
}
