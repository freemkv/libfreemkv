use super::*;
use crate::Error;
use std::io::Cursor;

fn written(write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> Vec<u8> {
    let mut b = Vec::new();
    write(&mut b).unwrap();
    b
}

// The crate error of a call that refused its data.
fn refused<T: std::fmt::Debug>(r: io::Result<T>) -> Option<Error> {
    let e = r.unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::InvalidData);
    crate::error::held(&e)
}

fn cut<T: std::fmt::Debug>(r: io::Result<T>) -> bool {
    r.unwrap_err().kind() == io::ErrorKind::UnexpectedEof
}

#[test]
fn ids_are_written_big_endian_at_their_width_and_read_back() {
    let encode = |id: u32, width: usize| {
        let b = written(|b| write_id(b, id));
        assert_eq!(b, id.to_be_bytes()[4 - width..], "{id:#x}");
        b
    };
    for (width, ids) in [
        (1, &[0x80, 0xA3, 0xFF][..]),
        (2, &[0x4286, 0x4282, 0x7FFF]),
        (3, &[0x22_B59C, 0x23_E383]),
        (4, &[EBML, SEGMENT, TRACKS, CLUSTER]),
    ] {
        for &id in ids {
            let b = encode(id, width);
            assert_eq!(read_id(&mut &b[..]).unwrap(), (id, width), "{id:#x}");
        }
    }
    // The first value of each width. None is a valid ID to read.
    for (width, id) in [(2, 0x0100), (3, 0x01_0000), (4, 0x0100_0000)] {
        encode(id, width);
    }
}

#[test]
fn an_id_without_a_width_marker_or_cut_short_is_refused() {
    let no_marker = read_id(&mut &[0x00u8, 0x11, 0x22, 0x33][..]);
    assert_eq!(refused(no_marker), Some(Error::Invalid));
    assert!(cut(read_id(&mut &[0x40u8][..])));
}

// The highest value of each width means "unknown size", so it takes the next width.
#[test]
fn sizes_are_written_at_their_width_and_read_back() {
    for (size, want) in [
        (0, &[0x80u8][..]),
        (1, &[0x81]),
        (0x7E, &[0xFE]),
        (0x7F, &[0x40, 0x7F]),
        (0x80, &[0x40, 0x80]),
        (0x3FFE, &[0x7F, 0xFE]),
        (0x3FFF, &[0x20, 0x3F, 0xFF]),
        (0x4000, &[0x20, 0x40, 0x00]),
        (0x1F_FFFE, &[0x3F, 0xFF, 0xFE]),
        (0x1F_FFFF, &[0x10, 0x1F, 0xFF, 0xFF]),
        (0x0FFF_FFFE, &[0x1F, 0xFF, 0xFF, 0xFE]),
        (0x0FFF_FFFF, &[0x01, 0, 0, 0, 0x0F, 0xFF, 0xFF, 0xFF]),
        (0x1_0000_0000, &[0x01, 0, 0, 1, 0, 0, 0, 0]),
        (
            0x00FF_FFFF_FFFF_FFFE,
            &[0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE],
        ),
    ] {
        let b = written(|b| write_size(b, size));
        assert_eq!(b, want, "{size:#x}");
        let back = read_size(&mut &b[..]).unwrap();
        assert_eq!(back, (size, want.len()), "{size:#x}");
    }
    // The unknown-size marker itself, and 2^56.
    for size in [0x00FF_FFFF_FFFF_FFFF, 0x0100_0000_0000_0000] {
        let mut b = Vec::new();
        assert_eq!(refused(write_size(&mut b, size)), Some(Error::Unencodable));
        assert!(b.is_empty(), "{size:#x}");
    }
}

#[test]
fn sizes_of_widths_never_written_are_read() {
    for (mut bytes, want) in [
        (&[0x08u8, 0, 0, 0, 1][..], (1, 5)),
        (&[0x04, 0, 0, 0, 0, 5], (5, 6)),
        (&[0x02, 0, 0, 0, 0, 0, 9], (9, 7)),
    ] {
        assert_eq!(read_size(&mut bytes).unwrap(), want);
    }
}

#[test]
fn a_size_of_all_ones_is_unknown_and_one_cut_short_is_an_error_at_every_width() {
    for width in 1..=8usize {
        let mut ones = vec![0xFFu8; width];
        ones[0] >>= width - 1;
        let read = read_size(&mut &ones[..]).unwrap();
        assert_eq!(read, (u64::MAX, width));
        assert!(cut(read_size(&mut &ones[..width - 1])), "width {width}");
    }
    let marker = written(write_unknown_size);
    assert_eq!(marker, [0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);

    // No width marker.
    let wider = [0x00u8, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(refused(read_size(&mut &wider[..])), Some(Error::Invalid));
}

#[test]
fn an_element_header_counts_its_id_and_size_bytes() {
    let mut b = written(|b| write_id(b, SEGMENT));
    write_unknown_size(&mut b).unwrap();
    let header = read_element_header(&mut &b[..]).unwrap();
    assert_eq!(header, (SEGMENT, u64::MAX, 12));
    let header = read_element_header(&mut &[0xA3u8, 0x8A][..]).unwrap();
    assert_eq!(header, (SIMPLE_BLOCK, 10, 2));
    assert!(cut(read_element_header(&mut &[0xA3u8, 0x40][..])));
}

// Zero takes one byte, and nothing is written at 5 to 7.
#[test]
fn uints_are_written_at_their_width_and_read_back() {
    for (len, vals) in [
        (1usize, &[0, 1, 127, 0xFF][..]),
        (2, &[0x0100, 0xFFFF]),
        (3, &[0x01_0000, 0xFF_FFFF]),
        (4, &[0x0100_0000, 0xFFFF_FFFF]),
        (8, &[0x1_0000_0000, 1_000_000_000_000]),
    ] {
        for &val in vals {
            let b = written(|b| write_uint(b, EBML_VERSION, val));
            assert_eq!(b[..3], [0x42, 0x86, 0x80 | len as u8], "{val:#x}");
            assert_eq!(b[3..], u64::to_be_bytes(val)[8 - len..], "{val:#x}");
            assert_eq!(read_uint_val(&mut &b[3..], len).unwrap(), val);
        }
    }
}

#[test]
fn a_uint_is_read_from_0_to_8_bytes() {
    let b = [0x12u8, 0x34, 0x56, 0x78, 0x9A, 0xBC, 0xDE, 0xF0, 0];
    for (len, want) in [(0, 0), (3, 0x12_3456), (8, 0x1234_5678_9ABC_DEF0)] {
        assert_eq!(read_uint_val(&mut &b[..], len).unwrap(), want);
    }
    assert_eq!(refused(read_uint_val(&mut &b[..], 9)), Some(Error::Invalid));
}

#[test]
fn ints_take_the_fewest_twos_complement_bytes() {
    for (val, want) in [
        (0, &[0x81u8, 0x00][..]),
        (-1, &[0x81, 0xFF]),
        (127, &[0x81, 0x7F]),
        (128, &[0x82, 0x00, 0x80]),
        (-128, &[0x81, 0x80]),
        (-129, &[0x82, 0xFF, 0x7F]),
        (i64::MIN, &[0x88, 0x80, 0, 0, 0, 0, 0, 0, 0]),
    ] {
        let b = written(|b| write_int(b, REFERENCE_BLOCK, val));
        assert_eq!(b, [&[0xFB][..], want].concat(), "{val}");
    }
}

#[test]
fn floats_are_written_as_doubles_and_read_back() {
    for val in [
        0.0,
        1.0,
        -1.0,
        std::f64::consts::PI,
        48000.0,
        7200000.0,
        f64::MIN,
        f64::MAX,
    ] {
        let b = written(|b| write_float(b, DURATION, val));
        assert_eq!(b, [&[0x44, 0x89, 0x88][..], &val.to_be_bytes()].concat());
        let back = read_float_val(&mut &b[3..], 8).unwrap();
        assert_eq!(back.to_bits(), val.to_bits(), "{val}");
    }
}

#[test]
fn a_float_is_read_from_0_4_or_8_bytes_only() {
    // 0.1 is not exact in an f32, so a wrong width shows.
    for val in [1.5f32, 0.1] {
        let back = read_float_val(&mut &val.to_be_bytes()[..], 4).unwrap();
        assert_eq!(back, f64::from(val));
    }
    assert_eq!(read_float_val(&mut &[0u8; 8][..], 0).unwrap(), 0.0);
    for len in [1, 2, 3, 5, 6, 7] {
        let read = read_float_val(&mut &[0u8; 8][..], len);
        assert_eq!(refused(read), Some(Error::Invalid), "{len}");
    }
}

// The size counts UTF-8 bytes, not characters.
#[test]
fn strings_and_binaries_are_written_with_their_byte_length_and_read_back() {
    for s in [
        "",
        "matroska",
        "freemkv",
        "Hello, World!",
        "unicode: \u{1F600}",
        "é",
    ] {
        let b = written(|b| write_string(b, EBML_DOC_TYPE, s));
        let head = [0x42, 0x82, 0x80 | s.len() as u8];
        assert_eq!(b, [&head[..], s.as_bytes()].concat(), "{s}");
        assert_eq!(read_string_val(&mut &b[3..], s.len()).unwrap(), s);
    }
    let b = written(|b| write_binary(b, CODEC_PRIVATE, &[0xDE, 0xAD, 0xBE, 0xEF, 0]));
    assert_eq!(b, [0x63, 0xA2, 0x85, 0xDE, 0xAD, 0xBE, 0xEF, 0]);
}

#[test]
fn a_string_ends_at_its_first_nul_and_must_be_utf8() {
    for (raw, want) in [(&b"ab\0\0"[..], "ab"), (b"\0\0\0", ""), (b"eng\0xx", "eng")] {
        let mut r = raw;
        assert_eq!(read_string_val(&mut r, raw.len()).unwrap(), want);
        assert!(r.is_empty(), "the padding is read too");
    }
    let bad = read_string_val(&mut &[0xFFu8, 0xFE][..], 2);
    assert_eq!(refused(bad), Some(Error::Invalid));
}

// `usize::MAX` would overflow any buffer reserved up front.
#[test]
fn a_binary_longer_than_its_source_is_refused() {
    let src = [1u8, 2, 3, 4];
    assert_eq!(read_binary_val(&mut &src[..], 4).unwrap(), src);
    for len in [100, 1 << 40, usize::MAX] {
        let read = read_binary_val(&mut &src[..], len);
        assert_eq!(refused(read), Some(Error::Invalid), "{len}");
    }
}

#[test]
fn a_master_states_the_size_of_its_body_in_a_file_and_in_a_buffer() {
    let long: Vec<u8> = (0..300u32).map(|i| (i % 251) as u8).collect();
    for body in [&[0u8; 0][..], &[0xAAu8], &[0x42, 0x86, 0x81, 0x01], &long] {
        let mut file = Cursor::new(Vec::new());
        let at = start_master(&mut file, SEGMENT).unwrap();
        file.write_all(body).unwrap();
        end_master(&mut file, at).unwrap();

        let mut buf = Vec::new();
        let at = start_master_buf(&mut buf, SEGMENT).unwrap();
        buf.extend_from_slice(body);
        end_master_buf_with(&mut buf, at, 0).unwrap();

        let size = (body.len() as u16).to_be_bytes();
        let head = [0x18u8, 0x53, 0x80, 0x67, 0x01, 0, 0, 0, 0, 0];
        let want = [&head[..], &size, body].concat();
        assert_eq!(file.into_inner(), want);
        assert_eq!(buf, want);
    }
}

#[test]
fn nested_masters_each_state_their_own_size() {
    let want = [
        &[0xA0u8, 0x01, 0, 0, 0, 0, 0, 0, 16, 0x11, 0x22][..],
        &[0x75, 0xA1, 0x01, 0, 0, 0, 0, 0, 0, 3, 0x33, 0x44, 0x55],
        &[0x66],
    ]
    .concat();

    let mut file = Cursor::new(Vec::new());
    let outer = start_master(&mut file, BLOCK_GROUP).unwrap();
    file.write_all(&[0x11, 0x22]).unwrap();
    let inner = start_master(&mut file, BLOCK_ADDITIONS).unwrap();
    file.write_all(&[0x33, 0x44, 0x55]).unwrap();
    end_master(&mut file, inner).unwrap();
    file.write_all(&[0x66]).unwrap();
    end_master(&mut file, outer).unwrap();
    assert_eq!(file.into_inner(), want);

    let mut buf = Vec::new();
    let outer = start_master_buf(&mut buf, BLOCK_GROUP).unwrap();
    buf.extend_from_slice(&[0x11, 0x22]);
    let inner = start_master_buf(&mut buf, BLOCK_ADDITIONS).unwrap();
    buf.extend_from_slice(&[0x33, 0x44, 0x55]);
    end_master_buf_with(&mut buf, inner, 0).unwrap();
    buf.push(0x66);
    end_master_buf_with(&mut buf, outer, 0).unwrap();
    assert_eq!(buf, want);
}

#[test]
fn a_master_outside_its_buffer_or_too_large_is_refused() {
    let mut buf = [0u8; 9];
    for (at, outside) in [(99, 0), (usize::MAX, 0), (0, u64::MAX), (0, 1 << 56)] {
        let end = end_master_buf_with(&mut buf, at, outside);
        assert_eq!(refused(end), Some(Error::Unencodable), "{at} {outside}");
    }
    assert_eq!(buf, [0; 9]);
}

// The top octets are out of reach of a real master: every octet differs, so a swap shows.
#[test]
fn fixed_width_vint8_is_big_endian_over_the_full_payload() {
    for (size, want) in [
        (
            0x00AA_BBCC_DDEE_FF11,
            [0x01, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11],
        ),
        (
            0x00FF_FFFF_FFFF_FFFE,
            [0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE],
        ),
    ] {
        assert_eq!(fixed_width_vint8(size), want);
    }
}

// 129 bytes would need the size byte 0xFF, which means "unknown size".
#[test]
fn void_element_range_and_encoding() {
    assert_eq!(void_element(2).unwrap(), [0xEC, 0x80]);
    let longest = [&[0xECu8, 0xFE][..], &[0; 126]].concat();
    assert_eq!(void_element(128).unwrap(), longest);
    for bad in [0, 1, 129] {
        assert_eq!(
            refused(void_element(bad)),
            Some(Error::Unencodable),
            "{bad}"
        );
    }
}
