use super::*;

#[test]
fn primaries_map_to_their_color_spaces() {
    assert_eq!(color_space_from_primaries(5), ColorSpace::Bt470bg);
    assert_eq!(color_space_from_primaries(6), ColorSpace::Smpte170m);
}
