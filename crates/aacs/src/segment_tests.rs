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

// Numbers from a retail disc: the index goes from 1 to 32 and begins again.
#[test]
fn a_table_is_read_record_by_record() {
    let records: Vec<_> = (0..64u32)
        .map(|i| {
            (
                i as u16 % 32 + 1,
                343_680 + i * 50_000,
                346_239 + i * 50_000,
            )
        })
        .collect();
    let read = parse_individual_segments(&build_tbl(&records)).expect("parse");
    let read: Vec<_> = read
        .iter()
        .map(|s| (s.index, s.start_spn, s.end_spn))
        .collect();
    assert_eq!(read, records);
}

#[test]
fn another_record_size_or_a_cut_table_is_refused() {
    let table = build_tbl(&[(1, 0, 10)]);
    assert!(parse_individual_segments(&table[..4]).is_none());
    for (at, value) in [(6, 20u16), (4, 99)] {
        let mut bad = table.clone();
        bad[at..at + 2].copy_from_slice(&value.to_be_bytes());
        assert!(parse_individual_segments(&bad).is_none(), "{at}");
    }
}

#[test]
fn empty_table_is_empty_not_none() {
    let tbl = build_tbl(&[]);
    assert_eq!(parse_individual_segments(&tbl), Some(Vec::new()));
}
