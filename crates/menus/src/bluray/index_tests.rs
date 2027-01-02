use super::*;

// An object of the index: its type in the top two bits, an HDMV program's number at 6.
fn obj(kind: u8, id_ref: u16) -> [u8; 12] {
    let mut b = [0u8; 12];
    b[0] = kind << 6;
    b[6..8].copy_from_slice(&id_ref.to_be_bytes());
    b
}

pub(crate) fn hdmv_obj(id_ref: u16) -> [u8; 12] {
    obj(1, id_ref)
}

pub(crate) fn bdj_obj() -> [u8; 12] {
    obj(2, 0)
}

pub(crate) fn build(first: [u8; 12], top: [u8; 12], titles: &[[u8; 12]]) -> Vec<u8> {
    let start = 48u32;
    let mut d = vec![0u8; start as usize + 4];
    d[0..8].copy_from_slice(b"INDX0300");
    d[8..12].copy_from_slice(&start.to_be_bytes());
    d.extend_from_slice(&first);
    d.extend_from_slice(&top);
    d.extend_from_slice(&(titles.len() as u16).to_be_bytes());
    d.extend_from_slice(titles.as_flattened());
    d
}

#[test]
fn parses_hdmv_first_play_and_titles() {
    let d = build(hdmv_obj(0), bdj_obj(), &[bdj_obj(), hdmv_obj(258)]);
    let idx = parse(&d).expect("parses");
    assert_eq!(idx.first_play, PlaybackObj::Hdmv { id_ref: 0 });
    assert_eq!(idx.top_menu, PlaybackObj::BdJ);
    let titles = [PlaybackObj::BdJ, PlaybackObj::Hdmv { id_ref: 258 }];
    assert_eq!(idx.titles, titles);
}

#[test]
fn rejects_bad_magic_and_truncation() {
    let mut d = build(hdmv_obj(3), hdmv_obj(0), &[hdmv_obj(1)]);
    assert!(parse(&d).is_some());
    for cut in 0..d.len() {
        assert!(parse(&d[..cut]).is_none(), "{cut}");
    }
    d[0] = b'X';
    assert!(parse(&d).is_none());
}

#[test]
fn rejects_title_count_over_the_cap() {
    // Real records, so only the cap can reject the larger table.
    let table = |n: usize| build(hdmv_obj(0), bdj_obj(), &vec![bdj_obj(); n]);
    assert!(parse(&table(MAX_TITLES)).is_some());
    assert!(parse(&table(MAX_TITLES + 1)).is_none());
}

#[test]
fn zero_titles_need_a_first_play_or_top_menu() {
    let d = build(hdmv_obj(0), bdj_obj(), &[]);
    assert!(parse(&d).expect("parses").titles.is_empty());
    let d = build(hdmv_obj(0xFFFF), hdmv_obj(0xFFFF), &[]);
    assert!(parse(&d).is_none());
}

// Types 0 and 3; the low bits of the byte are not of the type.
#[test]
fn unknown_object_types_parse_as_unknown() {
    let mut none = obj(0, 0);
    none[0] |= 0x3F;
    let d = build(none, obj(3, 0), &[obj(3, 0)]);
    let idx = parse(&d).expect("parses");
    assert_eq!(idx.first_play, PlaybackObj::Unknown);
    assert_eq!(idx.top_menu, PlaybackObj::Unknown);
    assert_eq!(idx.titles, [PlaybackObj::Unknown]);
}
