use super::super::lfsr::scramble_sector;
use super::*;
use crate::test_util::crackable_sector;

const TITLE_KEY: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
const SEED: [u8; 5] = [0x11, 0x22, 0x33, 0x44, 0x55];

// A typical start of an MPEG-2 PES packet.
const PES: [u8; 10] = [0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80, 0x05, 0x21];

// A scrambled sector with `plain` at byte 0x80.
fn synth_sector(title_key: &[u8; 5], seed: &[u8; 5], plain: &[u8; 10]) -> Vec<u8> {
    let mut sector = vec![0u8; SECTOR_LEN];
    sector[0..4].copy_from_slice(&[0x00, 0x00, 0x01, 0xBA]);
    sector[4] = 0x44; // '01': a 13818-1 pack
    sector[FLAG_BYTE] = 0x10;
    sector[SEED_OFFSET..SEED_OFFSET + 5].copy_from_slice(seed);
    sector[ENCRYPTED_START..ENCRYPTED_START + 10].copy_from_slice(plain);
    scramble_sector(title_key, &mut sector);
    sector
}

#[test]
fn the_key_is_recovered_from_ten_known_bytes() {
    let cases: [([u8; 5], [u8; 5]); 5] = [
        (TITLE_KEY, SEED),
        ([1, 2, 3, 4, 5], [0xDE, 0xAD, 0xBE, 0xEF, 0x42]),
        (
            [0xFE, 0xDC, 0xBA, 0x98, 0x76],
            [0x00, 0xFF, 0x80, 0x7F, 0x01],
        ),
        (
            [0x9A, 0x78, 0x56, 0x34, 0x12],
            [0xA5, 0x5A, 0x0F, 0xF0, 0xCC],
        ),
        ([0xFF; 5], [1; 5]),
    ];
    for (title_key, seed) in cases {
        let sector = synth_sector(&title_key, &seed, &PES);
        let crypted = sector[ENCRYPTED_START..].first_chunk().unwrap();
        assert_eq!(
            recover_title_key_from_plain(crypted, &PES, &seed),
            Some(title_key),
            "title={title_key:02x?} seed={seed:02x?}"
        );
    }
}

// It is the only gate between the search and a key handed to the caller.
#[test]
fn descramble_matches_accepts_only_the_key_the_sector_was_scrambled_with() {
    let sector = synth_sector(&TITLE_KEY, &SEED, &PES);
    assert!(descramble_matches(&sector, &TITLE_KEY, &PES));
    for bit in 0..40 {
        let mut wrong = TITLE_KEY;
        wrong[bit / 8] ^= 1u8 << (bit % 8);
        assert!(!descramble_matches(&sector, &wrong, &PES), "bit {bit}");
    }
    for byte in 0..10 {
        let mut other = PES;
        other[byte] ^= 1;
        assert!(
            !descramble_matches(&sector, &TITLE_KEY, &other),
            "byte {byte}"
        );
    }
}

#[test]
fn crack_title_key_needs_no_plaintext_when_a_run_goes_on_past_0x80() {
    for period in [2, 3, 5, 8, 16] {
        let sector = crackable_sector(&TITLE_KEY, &SEED, period);
        assert_eq!(crack_title_key(&sector), Some(TITLE_KEY), "period {period}");
    }
}

#[test]
fn a_buffer_longer_than_one_sector_still_yields_its_key() {
    let mut padded = crackable_sector(&TITLE_KEY, &SEED, 5);
    padded.extend_from_slice(&[0xA7u8; 512]);
    assert_eq!(crack_title_key(&padded), Some(TITLE_KEY));
}

// The body is ciphertext and its key can be found: only the flags (bits 4 and 5) say no.
#[test]
fn a_sector_without_scramble_bits_is_refused() {
    let mut sector = crackable_sector(&TITLE_KEY, &SEED, 5);
    assert!(attack_crib(&sector).is_some());
    for flags in [0x00, 0x40, 0x80, 0xC0] {
        sector[FLAG_BYTE] = flags;
        assert_eq!(crack_title_key(&sector), None, "{flags:#04x}");
        assert_eq!(attack_crib(&sector), None, "{flags:#04x}");
    }
}

const fn run_byte(at: usize, period: usize) -> u8 {
    0xD0 + (at % period) as u8
}

// A sector whose clear header ends in a run of `run_len` bytes that repeats every `period`;
// 0xFF from 0x80 on.
fn sector_with_trailing_run(period: usize, run_len: usize) -> Vec<u8> {
    let mut sector = vec![0u8; SECTOR_LEN];
    sector[FLAG_BYTE] = 0x10;
    sector[ENCRYPTED_START..].fill(0xFF);
    let start = ENCRYPTED_START - run_len;
    for (i, byte) in sector[start..ENCRYPTED_START].iter_mut().enumerate() {
        *byte = run_byte(start + i, period);
    }
    sector
}

// The run continued past 0x80.
fn expected_crib(period: usize) -> [u8; 10] {
    std::array::from_fn(|i| run_byte(ENCRYPTED_START + i, period))
}

// None of these periods divides 0x80, so the crib starts inside the pattern.
#[test]
fn attack_crib_continues_the_run_past_0x80() {
    let lengths = [11, 12, 13, 14, 15, 16, 20, 31].map(|len| (5, len));
    for (period, len) in lengths.into_iter().chain([(6, 19), (7, 22), (0x18, 73)]) {
        assert_eq!(
            attack_crib(&sector_with_trailing_run(period, len)),
            Some(expected_crib(period)),
            "period {period}, {len} bytes"
        );
    }
}

#[test]
fn attack_crib_refuses_a_run_shorter_than_two_cycles() {
    for (period, len) in [(8, 9), (8, 10), (0x18, 0x19)] {
        assert_eq!(attack_crib(&sector_with_trailing_run(period, len)), None);
    }
}

#[test]
fn attack_crib_refuses_a_header_where_nothing_repeats() {
    let mut sector = vec![0u8; SECTOR_LEN];
    for (x, b) in sector[..ENCRYPTED_START].iter_mut().enumerate() {
        *b = x as u8;
    }
    sector[FLAG_BYTE] = 0x10;
    assert_eq!(attack_crib(&sector), None);
}

#[test]
fn attack_crib_refuses_a_buffer_shorter_than_a_sector() {
    for len in [0x15usize, 0x40, 0x7F, SECTOR_LEN - 1] {
        let mut sector = vec![0x11u8; len];
        sector[FLAG_BYTE] = 0x30;
        assert_eq!(attack_crib(&sector), None, "{len} bytes");
    }
}

// The backward search must stop at offset 0.
#[test]
fn attack_crib_survives_a_run_that_fills_the_header() {
    let sector = sector_with_trailing_run(5, ENCRYPTED_START);
    assert_ne!(sector[FLAG_BYTE] & 0x30, 0, "the run itself sets the flags");
    assert_eq!(attack_crib(&sector), Some(expected_crib(5)));
}
