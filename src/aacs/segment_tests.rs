use super::*;
use crate::test_util::parts::extent;

#[test]
fn clip_byte_to_lba_walks_extents() {
    let extents = vec![
        extent(100, 10), // clip bytes [0, 20480)
        extent(500, 10), // clip bytes [20480, 40960)
    ];
    assert_eq!(clip_byte_to_lba(&extents, 0), Some(100));
    assert_eq!(clip_byte_to_lba(&extents, 2048), Some(101));
    assert_eq!(clip_byte_to_lba(&extents, 20480), Some(500)); // second extent
    assert_eq!(clip_byte_to_lba(&extents, 22528), Some(501));
    assert_eq!(clip_byte_to_lba(&extents, 40960), None); // past the clip
}
