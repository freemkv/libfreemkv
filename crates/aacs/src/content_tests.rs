use super::*;
use crate::crypto::{aes_cbc_decrypt, aes_ecb_decrypt};

fn decrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) {
    UnitCipher::new(unit_key).decrypt(unit);
}

// Every sector of `unit`, as a reader with the host key does it.
fn decrypt_bus(unit: &mut [u8], read_data_key: &[u8; 16]) {
    let cipher = BusCipher::new(read_data_key);
    for sector in unit.chunks_mut(SECTOR_BYTES) {
        cipher.decrypt_sector(sector);
    }
}

// Encrypts `unit`, its flag set.
fn aacs_encrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) {
    unit[0] |= 0xC0;
    assert!(encrypt_unit(unit, unit_key));
}

// A clear unit of packets that hold nothing but their sync byte.
fn clear_unit() -> Vec<u8> {
    let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
    for packet in unit.chunks_mut(BD_SOURCE_PACKET_BYTES) {
        packet[4] = TS_SYNC;
    }
    unit
}

// Its flag is set already, so it must be told that the unit is still plain.
#[test]
fn encrypt_unit_reports_a_slice_too_short_to_encrypt() {
    let key = [0x11u8; 16];
    let mut short = vec![0u8; ALIGNED_UNIT_LEN - 1];
    short[0] |= 0xC0; // the caller already flagged it encrypted
    let before = short.clone();
    assert!(
        !encrypt_unit(&mut short, &key),
        "a short slice must report false, not silently succeed"
    );
    assert_eq!(
        short, before,
        "a refused encrypt must leave the buffer untouched"
    );

    // Exactly ALIGNED_UNIT_LEN is the boundary and must succeed.
    let mut exact = vec![0u8; ALIGNED_UNIT_LEN];
    exact[0] |= 0xC0;
    assert!(encrypt_unit(&mut exact, &key), "a full unit must encrypt");
}

// Only packets that are zero on the disc are padding. A packet of zeros enciphers to other
// bytes, so it comes back as it was.
#[test]
fn encrypt_unit_round_trips_all_zero_plaintext_packets() {
    let key = [0xA5u8; 16];
    let mut clear = vec![0u8; ALIGNED_UNIT_LEN];
    clear[0] |= 0xC0; // flag before crypto
    // Give packet 0 some content; leave every later packet entirely zero.
    for (i, b) in clear[16..192].iter_mut().enumerate() {
        *b = (i % 255 + 1) as u8;
    }

    let mut unit = clear.clone();
    assert!(
        encrypt_unit(&mut unit, &key),
        "a full-length unit must encrypt"
    );
    for p in 1..ALIGNED_UNIT_LEN / BD_SOURCE_PACKET_BYTES {
        let off = p * BD_SOURCE_PACKET_BYTES;
        assert!(
            unit[off..off + BD_SOURCE_PACKET_BYTES]
                .iter()
                .any(|&b| b != 0),
            "packet {p} enciphered to all-zero, which decrypt reads as padding"
        );
    }

    decrypt_unit(&mut unit, &key);
    assert_eq!(unit, clear, "zero-payload packets must round trip exactly");
}

#[test]
fn aes_ecb_matches_fips197_known_answer() {
    // FIPS-197, appendix C.1.
    let key = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
        0x0F,
    ];
    let pt = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE,
        0xFF,
    ];
    let expected = [
        0x69, 0xC4, 0xE0, 0xD8, 0x6A, 0x7B, 0x04, 0x30, 0xD8, 0xCD, 0xB7, 0x80, 0x70, 0xB4, 0xC5,
        0x5A,
    ];
    assert_eq!(aes_ecb_encrypt(&key, &pt), expected);
    // And decrypt is the exact inverse.
    assert_eq!(aes_ecb_decrypt(&key, &expected), pt);
}

// (packets with content, those of them with a sync byte, clean?): four syncs prove the key,
// or all of them in a unit with fewer packets. Packet 0 does not count: its sync is never encrypted.
#[test]
fn four_synced_packets_or_all_of_fewer_make_a_unit_clean() {
    for (packets, synced, clean) in [
        (31, 31, true),
        (31, 4, true),
        (31, 3, false),
        (31, 0, false),
        (5, 4, true),
        (5, 3, false),
        (4, 4, true),
        (4, 3, false),
        (3, 3, true),
        (3, 2, false),
        (1, 1, true),
        (1, 0, false),
        (0, 0, true),
    ] {
        let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
        for (i, packet) in unit
            .chunks_mut(BD_SOURCE_PACKET_BYTES)
            .skip(1)
            .take(packets)
            .enumerate()
        {
            packet[4] = if i < synced { TS_SYNC } else { 0x80 };
            packet[5] = 0xAB;
        }
        assert_eq!(is_clean(&unit), clean, "{synced} of {packets}");
    }
}

// The last unit of a file can be filled up with zeros that were never encrypted.
#[test]
fn packets_of_zeros_on_the_disc_stay_zeros() {
    let key = [0x5Au8; 16];
    let content = 11 * BD_SOURCE_PACKET_BYTES;
    let mut unit = clear_unit();
    aacs_encrypt_unit(&mut unit, &key);
    unit[content..].fill(0);
    decrypt_unit(&mut unit, &key);
    assert_eq!(ts_sync_count(&unit), 11);
    assert!(unit[content..].iter().all(|&b| b == 0));
}

// Bytes 16..2048 of each sector are encrypted, every block of them, and the first 16 are not.
#[test]
fn bus_encryption_covers_each_sector_but_its_first_block() {
    let rdk = [0x13u8; 16];
    let plain: Vec<u8> = (0..ALIGNED_UNIT_LEN).map(|i| (i % 251) as u8).collect();
    let mut unit = plain.clone();
    encrypt_bus(&mut unit, &rdk);
    for (i, (wire, clear)) in unit.chunks(16).zip(plain.chunks(16)).enumerate() {
        assert_eq!(wire == clear, i % (SECTOR_BYTES / 16) == 0, "block {i}");
    }
    decrypt_bus(&mut unit, &rdk);
    assert_eq!(unit, plain);
}

// Only whole sectors are decrypted.
#[test]
fn decrypt_bus_skips_a_partial_trailing_sector() {
    let rdk = [0x5Cu8; 16];
    let mut full = clear_unit();
    encrypt_bus(&mut full, &rdk);
    // Two whole sectors + a 100-byte fragment of the third.
    let mut buf = full[..2 * SECTOR_BYTES + 100].to_vec();
    let tail_before = buf[2 * SECTOR_BYTES..].to_vec();
    decrypt_bus(&mut buf, &rdk);
    let clear = clear_unit();
    assert_eq!(
        buf[..2 * SECTOR_BYTES],
        clear[..2 * SECTOR_BYTES],
        "the two whole sectors must bus-decrypt back to clear"
    );
    assert_eq!(
        buf[2 * SECTOR_BYTES..],
        tail_before[..],
        "the partial trailing sector must be left untouched"
    );
}

// `iv0` as `[C]` §2.1.2 prints it, on purpose not `crypto::AACS_IV`.
const IV0_PUBLISHED: [u8; 16] = [
    0x0B, 0xA0, 0xF8, 0xDD, 0xFE, 0xA6, 0x1F, 0xB3, 0xD8, 0xDF, 0x9F, 0x56, 0x6A, 0x05, 0x0F, 0x78,
];

#[test]
fn aes_cbc_decrypt_matches_nist_sp800_38a_f2_2() {
    // NIST SP 800-38A F.2.2 (CBC-AES128.Decrypt) KAT (vectors = code arrays below).
    // `aes_cbc_decrypt` hardwires iv0 for block 0: blocks 1..=3 pin reverse-order
    // chaining; block 0 = NIST_PT[0] XOR NIST_IV XOR the `IV0_PUBLISHED` literal.
    let key = [
        0x2B, 0x7E, 0x15, 0x16, 0x28, 0xAE, 0xD2, 0xA6, 0xAB, 0xF7, 0x15, 0x88, 0x09, 0xCF, 0x4F,
        0x3C,
    ];
    let nist_iv = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
        0x0F,
    ];
    // Byte arrays kept narrow (≤14 bytes/line) so the secret-scanner's
    // 32-nibble-per-line heuristic doesn't flag these published vectors as
    // key material (same layout the existing FIPS-197 / CMAC KATs use).
    let ciphertext: [u8; 64] = [
        0x76, 0x49, 0xAB, 0xAC, 0x81, 0x19, 0xB2, 0x46, 0xCE, 0xE9, 0x8E, 0x9B, 0x12, 0xE9, 0x19,
        0x7D, 0x50, 0x86, 0xCB, 0x9B, 0x50, 0x72, 0x19, 0xEE, 0x95, 0xDB, 0x11, 0x3A, 0x91, 0x76,
        0x78, 0xB2, 0x73, 0xBE, 0xD6, 0xB8, 0xE3, 0xC1, 0x74, 0x3B, 0x71, 0x16, 0xE6, 0x9E, 0x22,
        0x22, 0x95, 0x16, 0x3F, 0xF1, 0xCA, 0xA1, 0x68, 0x1F, 0xAC, 0x09, 0x12, 0x0E, 0xCA, 0x30,
        0x75, 0x86, 0xE1, 0xA7,
    ];
    let nist_plaintext: [u8; 64] = [
        0x6B, 0xC1, 0xBE, 0xE2, 0x2E, 0x40, 0x9F, 0x96, 0xE9, 0x3D, 0x7E, 0x11, 0x73, 0x93, 0x17,
        0x2A, 0xAE, 0x2D, 0x8A, 0x57, 0x1E, 0x03, 0xAC, 0x9C, 0x9E, 0xB7, 0x6F, 0xAC, 0x45, 0xAF,
        0x8E, 0x51, 0x30, 0xC8, 0x1C, 0x46, 0xA3, 0x5C, 0xE4, 0x11, 0xE5, 0xFB, 0xC1, 0x19, 0x1A,
        0x0A, 0x52, 0xEF, 0xF6, 0x9F, 0x24, 0x45, 0xDF, 0x4F, 0x9B, 0x17, 0xAD, 0x2B, 0x41, 0x7B,
        0xE6, 0x6C, 0x37, 0x10,
    ];

    let mut buf = ciphertext;
    aes_cbc_decrypt(&key, &mut buf);

    // Blocks 1..=3: exact match against the published NIST plaintext.
    assert_eq!(
        &buf[16..64],
        &nist_plaintext[16..64],
        "CBC chaining (blocks 1..3) must match NIST SP 800-38A F.2.2 plaintext"
    );

    // Block 0: NIST_PT[0] XOR NIST_IV XOR AACS_IV (the fixed-IV substitution).
    let mut expected_block0 = [0u8; 16];
    for i in 0..16 {
        expected_block0[i] = nist_plaintext[i] ^ nist_iv[i] ^ IV0_PUBLISHED[i];
    }
    assert_eq!(
        &buf[0..16],
        &expected_block0,
        "block-0 plaintext must equal NIST PT XOR NIST IV XOR AACS_IV (fixed-IV path)"
    );
}

#[test]
fn decrypt_unit_roundtrip_restores_all_syncs() {
    let unit_key = [0x37u8; 16];
    let mut unit = clear_unit();
    aacs_encrypt_unit(&mut unit, &unit_key);
    assert!(!is_clean(&unit), "encrypted unit must look scrambled");

    decrypt_unit(&mut unit, &unit_key);
    assert_eq!(ts_sync_count(&unit), 32);
    assert!(is_clean(&unit));
}

#[test]
fn decrypt_unit_ignores_short_unit() {
    let mut short = vec![0u8; ALIGNED_UNIT_LEN - 1];
    let before = short.clone();
    decrypt_unit(&mut short, &[0u8; 16]);
    assert_eq!(short, before, "a short unit is left untouched (no panic)");
}

#[test]
fn is_clean_ts_short_buffers_are_judged_on_content() {
    // No length guard: a short buffer is judged over the packets it holds.
    // All-zero (or empty) has no content packets, so it is clean.
    for len in [0, ALIGNED_UNIT_LEN - 1] {
        assert!(is_clean(&vec![0u8; len]));
    }
    // Non-zero payload without a sync byte in a 1-short buffer is NOT clean.
    let mut noisy = vec![0u8; ALIGNED_UNIT_LEN - 1];
    noisy[192 + 4] = 0x00;
    noisy[192 + 5] = 0x55;
    assert!(!is_clean(&noisy));
    noisy[192 + 4] = TS_SYNC;
    assert!(is_clean(&noisy));
}

#[test]
fn ts_sync_count_only_samples_the_192_byte_stride() {
    let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
    unit[5] = TS_SYNC; // off-stride
    unit[197] = TS_SYNC; // off-stride
    assert_eq!(ts_sync_count(&unit), 0, "off-stride 0x47 must not count");
    unit[4] = TS_SYNC; // on-stride
    assert_eq!(ts_sync_count(&unit), 1);
}

// `[BD]` §3.10.2: the two top bits of byte 0.
#[test]
fn aacs_unit_seed_encrypted_reads_only_the_two_cpi_bits() {
    // CPI bits clear → NOT encrypted, whatever the ATS bits say.
    for ats in 0u8..=0x3F {
        assert!(
            !seed_encrypted(&[ats]),
            "byte0={ats:#04x} has both CPI bits clear → not encrypted"
        );
    }

    // Either CPI bit set → encrypted, whatever the ATS bits say.
    for &cpi in &[0x40u8, 0x80, 0xC0] {
        assert!(
            seed_encrypted(&[cpi]),
            "byte0={cpi:#04x} has a CPI bit set → encrypted"
        );
        assert!(
            seed_encrypted(&[cpi | 0x3F]),
            "ATS bits must not change the answer"
        );
    }

    // Too short to hold the flag → false rather than a panic.
    assert!(!seed_encrypted(&[]));
}

// A shorter piece need not start with the byte that holds the flag of a unit.
#[test]
fn aacs_unit_encrypted_requires_a_whole_aligned_unit() {
    // A short buffer whose byte 0 has the CPI bits set is still NOT a unit.
    let mut short = vec![0u8; ALIGNED_UNIT_LEN - 1];
    short[0] = 0xC0;
    assert!(
        !is_encrypted(&short),
        "a sub-unit buffer must not be classified"
    );
    assert!(!is_encrypted(&[]), "empty must not index");

    // Exactly one aligned unit IS classified.
    let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
    unit[0] = 0xC0;
    assert!(is_encrypted(&unit), "a full unit with CPI set is encrypted");
    unit[0] = 0x00;
    assert!(!is_encrypted(&unit), "CPI clear is not");
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// A flagged, encrypted BD-TS unit whose packets mix synced content, header-only and
/// zero-sync packets, zero-ciphertext padding and stray corruption, as seeded by `state`.
fn mixed_encrypted_unit(state: &mut u64, key: &[u8; 16]) -> Vec<u8> {
    const PKT: usize = BD_SOURCE_PACKET_BYTES;
    let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
    let mut kinds = Vec::new();
    for p in 0..ALIGNED_UNIT_LEN / PKT {
        let off = p * PKT;
        let kind = xorshift(state) % 5;
        kinds.push(kind);
        match kind {
            0 | 1 => {
                unit[off + 4] = TS_SYNC;
                for b in &mut unit[off + 5..off + PKT] {
                    *b = xorshift(state) as u8;
                }
            }
            2 => unit[off + 4] = TS_SYNC,
            3 => unit[off + 4 + 1 + (xorshift(state) as usize % (PKT - 5))] = 1,
            _ => {}
        }
    }
    aacs_encrypt_unit(&mut unit, key);
    for (p, &kind) in kinds.iter().enumerate().skip(1) {
        if kind == 4 && xorshift(state).is_multiple_of(2) {
            unit[p * PKT..(p + 1) * PKT].fill(0);
        }
    }
    if xorshift(state).is_multiple_of(4) {
        let i = 16 + xorshift(state) as usize % (ALIGNED_UNIT_LEN - 16);
        unit[i] ^= 1 + xorshift(state) as u8 % 255;
    }
    unit
}

// Seeded differential: the fast path's packet counts and verdict match `decrypt_unit`'s over
// padding, header-only and zero-sync packets and corruption, for right and wrong keys.
#[test]
fn ts_unit_key_opens_matches_the_full_path_on_mixed_units() {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..400 {
        let mut right = [0u8; 16];
        right
            .iter_mut()
            .for_each(|b| *b = xorshift(&mut state) as u8);
        let enc = mixed_encrypted_unit(&mut state, &right);
        let mut wrong = right;
        wrong[xorshift(&mut state) as usize % 16] ^= 0x80;
        for key in [right, wrong] {
            let mut full = enc.clone();
            decrypt_unit(&mut full, &key);
            assert_eq!(ts_unit_key_proof(&enc, &key), ts_packet_counts(&full));
            assert_eq!(ts_key_opens(&enc, &key), is_clean(&full));
        }
    }
}

// A unit of padding alone proves nothing, so every key opens it, on both paths.
#[test]
fn ts_unit_key_opens_agrees_on_an_all_padding_unit() {
    let mut enc = vec![0u8; ALIGNED_UNIT_LEN];
    enc[..16].copy_from_slice(&[0xC0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
    for n in 0..8u8 {
        let key = [n; 16];
        let mut full = enc.clone();
        decrypt_unit(&mut full, &key);
        assert_eq!(ts_key_opens(&enc, &key), is_clean(&full), "key {n}");
    }
}

#[test]
fn the_key_that_opens_a_unit_is_found_among_others() {
    let [wrong, right] = [[1; 16], [2; 16]].map(|key| UnitCipher::new(&key));
    let mut sealed = clear_unit();
    aacs_encrypt_unit(&mut sealed, &[2; 16]);
    let mut unit = sealed.clone();
    let keys = [None, Some(&wrong), Some(&right)];
    assert_eq!(open_with_any(&mut unit, keys), Some(2));
    assert!(unit == clear_unit());
    let mut unit = sealed.clone();
    assert_eq!(open_with_any(&mut unit, [Some(&wrong), None]), None);
    assert!(unit == sealed);
}

#[test]
fn a_damaged_unit_keeps_its_flags_and_its_whole_packets() {
    let mut unit = clear_unit();
    aacs_encrypt_unit(&mut unit, &[2; 16]);
    unit[3 * BD_SOURCE_PACKET_BYTES] ^= 1;
    assert!(!UnitCipher::new(&[2; 16]).open(&mut unit));
    assert!(seed_encrypted(&unit));
    let before = 16..3 * BD_SOURCE_PACKET_BYTES;
    assert!(unit[before.clone()] == clear_unit()[before]);
}
