use super::*;

#[test]
fn bit_reader_read_ue_exp_golomb_table() {
    // ue(v) codes from H.264 Table 9-1: code_num 0='1', 1='010', 2='011',
    // 3='00100'. Each crafted byte is left-aligned (MSB-first).
    assert_eq!(BitReader::new(&[0x80]).read_ue(), Some(0)); // 1_______
    assert_eq!(BitReader::new(&[0x40]).read_ue(), Some(1)); // 010_____
    assert_eq!(BitReader::new(&[0x60]).read_ue(), Some(2)); // 011_____
    assert_eq!(BitReader::new(&[0x20]).read_ue(), Some(3)); // 00100___
    assert_eq!(BitReader::new(&[0x28]).read_ue(), Some(4)); // 00101___
}

#[test]
fn bit_reader_read_ue_sequence_and_bits() {
    // '1' '011' '00101' = ue(0), ue(2), ue(4) across the bitstream.
    // 1 011 00101 -> 1011 0010 1 -> 0xB2, 0x80.
    let mut br = BitReader::new(&[0xB2, 0x80]);
    assert_eq!(br.read_ue(), Some(0));
    assert_eq!(br.read_ue(), Some(2));
    assert_eq!(br.read_ue(), Some(4));
}

#[test]
fn bit_reader_truncation_and_skip() {
    // Empty buffer → None, no panic.
    assert_eq!(BitReader::new(&[]).read_ue(), None);
    // skip_bits up to the end, and no further.
    let mut br = BitReader::new(&[0xFF]);
    assert_eq!(br.skip_bits(8), Some(()));
    assert_eq!(br.skip_bits(1), None);
    assert_eq!(BitReader::new(&[0xFF]).skip_bits(9), None);
    // read_bit MSB-first.
    let mut b = BitReader::new(&[0b1010_0000]);
    assert_eq!(b.read_bit(), Some(1));
    assert_eq!(b.read_bit(), Some(0));
    assert_eq!(b.read_bit(), Some(1));
}

// The offset is that of the first whole `00 00 01` triple at or after `from`: in a 4-byte
// start code it is the second `00`.
#[test]
fn find_start_code_reports_the_triple_at_or_after_from() {
    let two: &[u8] = &[0, 0, 1, 0x65, 0xFF, 0, 0, 1, 9];
    let cases: [(&[u8], usize, Option<usize>); 14] = [
        (&[0, 0, 1, 0x65], 0, Some(0)),
        (&[0, 0, 0, 1, 0x65], 0, Some(1)),
        (&[0xAB, 0, 0, 0, 1, 0x67], 0, Some(2)),
        (&[0xFF, 0xFF, 0, 0, 1, 9], 0, Some(2)),
        (&[0, 0, 0, 0, 0, 1, 0x42], 0, Some(3)),
        (two, 0, Some(0)),
        (two, 1, Some(5)),
        (&[0xFF, 0xFF, 0xFF, 0, 0, 1], 3, Some(3)),
        (&[0, 0, 1, 0xFF], 2, None),
        (&[0, 0, 1], 100, None),
        (&[], 0, None),
        (&[0, 0], 0, None),
        (&[0, 0, 0, 0], 0, None),
        (&[0, 0, 2, 0, 0, 0], 0, None),
    ];
    for (data, from, want) in cases {
        assert_eq!(find_start_code(data, from), want, "{data:02X?} from {from}");
    }
}

#[test]
fn read_ue_thirty_one_leading_zeros_is_still_a_valid_code() {
    // 31 leading zero bits, a stop bit, 31 zero info bits: a legal ue(v) code
    // with code_num = 2^31 - 1. The truncation guard `leading_zeros > 31` must
    // NOT trip on 31 — only 32; a `>= 31` mutant aborts one bit early.
    let data = [0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(BitReader::new(&data).read_ue(), Some(u32::MAX >> 1));
}

#[test]
fn read_ue_thirty_two_leading_zeros_is_rejected() {
    // 32 zeros, a stop bit, 32 info bits: one past the cap, so None (not a code
    // whose `1 << 32` would overflow).
    let data = [0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(BitReader::new(&data).read_ue(), None);
}

// A field read at once is the same bits read one by one, at every offset and width, and the
// field that would run past the end is refused.
#[test]
fn a_bit_field_equals_its_single_bits() {
    let data = [0xA5, 0x3C, 0xFF, 0x00, 0x81, 0x7E, 0xC3];
    for from in 0..24 {
        for n in 0..=32 {
            let (mut whole, mut single) = (BitReader::new(&data), BitReader::new(&data));
            whole.skip_bits(from).unwrap();
            single.skip_bits(from).unwrap();
            let bits = (0..n).fold(0, |v, _| (v << 1) | single.read_bit().unwrap());
            assert_eq!(whole.read_bits(n), Some(bits), "{n} bits at {from}");
            assert_eq!(whole.read_bit(), single.read_bit(), "behind {n} at {from}");
        }
    }
    let mut r = BitReader::new(&data[..4]);
    r.skip_bits(1).unwrap();
    assert_eq!(r.read_bits(32), None);
}

// Emulation prevention (H.264 §7.4.1): only an 0x03 behind two or more zeros is dropped, and
// dropping it restarts the zero count.
#[test]
fn unescape_ebsp_drops_only_emulation_prevention_bytes() {
    let cases: [(&[u8], &[u8]); 9] = [
        (&[0, 0, 3, 0x42], &[0, 0, 0x42]),
        (&[0, 0, 3, 0x80, 0, 0x30], &[0, 0, 0x80, 0, 0x30]),
        (&[0, 0, 0, 3, 0x42], &[0, 0, 0, 0x42]),
        (&[0, 0, 3, 3], &[0, 0, 3]),
        (&[0, 0, 3, 0, 0, 3], &[0, 0, 0, 0]),
        (&[3, 3], &[3, 3]),
        (&[1, 0, 3], &[1, 0, 3]),
        (&[0, 3, 0x42], &[0, 3, 0x42]),
        (&[0xAA, 0xBB, 3, 0xCC], &[0xAA, 0xBB, 3, 0xCC]),
    ];
    for (ebsp, rbsp) in cases {
        assert_eq!(unescape_ebsp(ebsp, ebsp.len()), rbsp, "{ebsp:02X?}");
    }
}
