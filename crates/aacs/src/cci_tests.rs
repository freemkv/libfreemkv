use super::*;

/// A usage file of one CPS unit: `blocks` of (type, version, data) in the Primary CCI Area.
fn usage_file(blocks: &[(u16, u16, &[u8])]) -> Vec<u8> {
    let mut f = (blocks.len() as u16).to_be_bytes().to_vec();
    f.resize(16, 0);
    for (kind, version, data) in blocks {
        f.extend(kind.to_be_bytes());
        f.extend(version.to_be_bytes());
        f.extend((data.len() as u16).to_be_bytes());
        f.extend(*data);
    }
    f.resize(4096, 0);
    f
}

/// Basic CCI of `titles` titles, the first and the ninth of them enhanced.
fn basic(copy: u8, output: u8, titles: u16) -> [u8; 132] {
    let mut d = [0u8; 132];
    (d[0], d[1], d[4], d[5]) = (copy, output, 0x80, 0x80);
    d[2..4].copy_from_slice(&titles.to_be_bytes());
    d
}

fn parse(copy: u8, output: u8) -> BasicCci {
    let f = usage_file(&[(0x0101, 0x0100, &basic(copy, output, 9))]);
    parse_cps_unit_usage(&f, AacsVersion::V10).expect("a whole file")
}

#[test]
fn the_flags_of_a_usage_file() {
    use CopyControl::*;
    for (bits, want) in [(0, Free), (1, NoMoreCopies), (2, OneGeneration), (3, Never)] {
        // Reserved bits are ignored.
        assert_eq!(parse(bits | 0xF8, 0xE0).copy_control, want);
    }
    // EPN and the image constraint are asserted by a 0, digital-only by a 1.
    let off = parse(0b100, 0b1_0000);
    assert!(!off.epn && !off.image_constraint && !off.digital_only);
    let on = parse(0b000, 0b0_1011);
    assert!(on.epn && on.image_constraint && on.digital_only);
    assert_eq!((off.analog_protection, on.analog_protection), (0, 3));
    assert_eq!((on.titles, on.enhanced_titles), (9, 2));
}

/// The bits past Num_of_Title are reserved, and the field holds 1024 titles at most.
#[test]
fn only_the_bits_of_the_titles_count() {
    let of = |titles| {
        let f = usage_file(&[(0x0101, 0x0100, &basic(3, 0, titles))]);
        parse_cps_unit_usage(&f, AacsVersion::V10).map(|c| c.enhanced_titles)
    };
    let counts = [0, 1, 8, 9, 1024, 1025].map(of);
    assert_eq!(counts, [Some(0), Some(1), Some(1), Some(2), Some(2), None]);
}

/// Blocks of another type or a higher version are passed over (`[BD]` §3.9.4.1).
#[test]
fn an_unknown_block_is_passed_over() {
    let data = basic(3, 0, 1);
    let of = |blocks: &[(u16, u16, &[u8])]| {
        parse_cps_unit_usage(&usage_file(blocks), AacsVersion::V10).map(|c| c.copy_control)
    };
    let never = Some(CopyControl::Never);
    assert_eq!(
        of(&[(0x0112, 0x0100, &[7; 9]), (0x0101, 0x0100, &data)]),
        never
    );
    assert_eq!(
        of(&[(0x0101, 0x0200, &[7; 9]), (0x0101, 0x0100, &data)]),
        never
    );
    assert_eq!(of(&[(0x0101, 0x0200, &data)]), None, "a higher version");
    assert_eq!(
        of(&[(0x0101, 0x0100, &data[..131])]),
        None,
        "a wrong length"
    );
    assert_eq!(of(&[]), None, "no Basic CCI");
}

#[test]
fn a_damaged_usage_file_or_one_of_aacs_2_is_unknown() {
    let f = usage_file(&[(0x0101, 0x0100, &basic(3, 0, 1))]);
    for len in 0..f.len() {
        let whole = len >= 16 + 6 + 132;
        let got = parse_cps_unit_usage(&f[..len], AacsVersion::V10);
        assert_eq!(got.is_some(), whole, "{len}");
    }
    assert_eq!(parse_cps_unit_usage(&[0; 4096], AacsVersion::V10), None);
    for version in [AacsVersion::V20, AacsVersion::V21] {
        assert_eq!(parse_cps_unit_usage(&f, version), None, "{version:?}");
    }
    // Basic CCI lies in the Primary CCI Area, which ends at byte 2048.
    let far = usage_file(&[
        (0x0112, 0x0100, &[0; 2000]),
        (0x0101, 0x0100, &basic(3, 0, 1)),
    ]);
    assert_eq!(parse_cps_unit_usage(&far, AacsVersion::V10), None);
}

#[test]
fn the_data_of_the_basic_cci_is_given_as_recorded() {
    let data = basic(2, 0x11, 9);
    let f = usage_file(&[(0x0112, 0x0100, &[7; 9]), (0x0101, 0x0100, &data)]);
    assert_eq!(basic_cci_data(&f, AacsVersion::V10), Some(&data));
    assert_eq!(basic_cci_data(&f, AacsVersion::V20), None);
    assert_eq!(basic_cci_data(&f[..40], AacsVersion::V10), None);
}

#[test]
fn only_a_unit_without_any_limit_is_unencrypted() {
    // Copies free, EPN and image constraint not asserted, basic titles alone.
    let mut free = basic(0b100, 0b1_0000, 9);
    (free[4], free[5]) = (0, 0);
    let of = |blocks: &[(u16, u16, &[u8])]| is_unencrypted(&usage_file(blocks), AacsVersion::V10);
    assert!(of(&[(0x0101, 0x0100, &free)]));
    assert!(of(&[(0x0112, 0x0100, &[7; 9]), (0x0101, 0x0100, &free)]));
    assert!(
        !of(&[(0x0111, 0x0100, &[7; 9]), (0x0101, 0x0100, &free)]),
        "online"
    );
    assert!(
        !of(&[(0x0101, 0x0100, &free), (0x0111, 0x0100, &[7; 9])]),
        "online, said behind the Basic CCI"
    );
    let mut cut = usage_file(&[(0x0101, 0x0100, &free), (0x0111, 0x0100, &[7; 9])]);
    cut.truncate(16 + 6 + free.len() + 8);
    assert!(
        !is_unencrypted(&cut, AacsVersion::V10),
        "a block is cut off"
    );
    for (at, value) in [
        (0, 0b101),
        (0, 0),
        (1, 0),
        (1, 0b1_1000),
        (1, 0b1_0001),
        (5, 0x80),
    ] {
        let mut limited = free;
        limited[at] = value;
        assert!(!of(&[(0x0101, 0x0100, &limited)]), "byte {at}: {value:#b}");
    }
    let f = usage_file(&[(0x0101, 0x0100, &free)]);
    assert!(!is_unencrypted(&f, AacsVersion::V20));
    assert!(!is_unencrypted(&f[..100], AacsVersion::V10));
    assert!(!of(&[]));
}
