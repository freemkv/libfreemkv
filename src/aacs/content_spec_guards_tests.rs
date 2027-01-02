use super::*;
use crate::spec::keys::KS_3_CBC_PER_UNIT;

const KCU: [u8; 16] = [
    0x6B, 0x1D, 0xE2, 0x04, 0x93, 0x5A, 0xC7, 0x38, 0x0F, 0xB4, 0x71, 0x2E, 0xD9, 0x86, 0x45, 0x10,
];

// A unit with no all-zero packet and a flagged, varied seed.
fn unit(salt: u8) -> Vec<u8> {
    let mut u: Vec<u8> = (0..ALIGNED_UNIT_LEN)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(salt) | 1)
        .collect();
    u[0] |= 0xC0;
    u
}

/// per spec; do not change without a spec citation proving otherwise — KS-3 [BD]
/// §3.10.1: "A new CBC cipher chain is started for each Aligned Unit": the mapped decrypt
/// of a multi-unit buffer, in either order, never chains one unit into the next.
#[test]
fn cbc_chain_restarts_every_unit() {
    use crate::decrypt::{AacsKeyMap, DecryptKeys, Phase, decrypt_sectors_mapped};
    assert!(
        KS_3_CBC_PER_UNIT
            .text
            .contains("new CBC cipher chain is started for each")
    );
    // Encrypted TS units (sync at +4, CPI 11₂ per packet) so the mapped path decrypts.
    let plain: Vec<Vec<u8>> = (0..2)
        .map(|i| {
            let mut u = unit(40 + i);
            for p in u.chunks_mut(crate::consts::BD_SOURCE_PACKET_BYTES) {
                p[0] |= 0xC0;
                p[4] = 0x47;
            }
            u
        })
        .collect();
    let enc: Vec<Vec<u8>> = plain
        .iter()
        .map(|p| {
            let mut u = p.clone();
            assert!(encrypt_unit(&mut u, &KCU));
            u
        })
        .collect();
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, KCU)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = AacsKeyMap::from_ranges_phased(vec![(0, 2 * ALIGNED_UNIT_SECTORS, 0, Phase::All)]);
    for order in [[0, 1], [1, 0]] {
        let mut buf: Vec<u8> = order.iter().flat_map(|&i| enc[i].clone()).collect();
        decrypt_sectors_mapped(&mut buf, &keys, 0, &map).expect("both units keyed");
        // KS-5: a decrypted unit's CPI reads 00₂ (KU design §5.4); the chain rule is KS-3.
        let want: Vec<u8> = order
            .iter()
            .flat_map(|&i| cpi_cleared(plain[i].clone()))
            .collect();
        assert!(
            buf == want,
            "order {order:?}: each unit decrypts on its own chain"
        );
    }
}
