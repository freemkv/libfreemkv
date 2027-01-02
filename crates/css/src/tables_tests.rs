use super::*;

// FNV-1a over a whole table: any wrong entry shows.
fn fnv1a(table: &[u8]) -> u64 {
    table.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

#[test]
fn the_contents_of_the_tables_are_pinned() {
    assert_eq!(fnv1a(&TAB1), 0xcdb8_7228_1c08_c265, "TAB1");
    assert_eq!(fnv1a(&TAB2), 0x79e0_69d7_0f3d_2f25, "TAB2");
    assert_eq!(fnv1a(&TAB3), 0x3675_d9bb_d6db_0725, "TAB3");
    assert_eq!(fnv1a(&TAB4), 0x7492_6a86_12ae_c825, "TAB4");
    assert_eq!(fnv1a(&TAB5), 0x0dde_8e9e_3696_d225, "TAB5");
}
