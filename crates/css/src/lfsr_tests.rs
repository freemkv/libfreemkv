use super::*;

const KEY: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];

fn sector_of(fill: u8, flags: u8, len: usize) -> Vec<u8> {
    let mut sector = vec![fill; len];
    sector[0x14] = flags;
    sector[0x54..0x59].copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x42]);
    sector
}

// This cipher's own output, written down: a change shows even where both directions agree.
#[test]
fn descramble_output_is_pinned() {
    let mut sector = sector_of(0xAA, 0x30, 2048);
    descramble_sector(&KEY, &mut sector);
    assert_eq!(
        sector[0x80..0x90],
        [
            0x81, 0x92, 0x24, 0xA2, 0x46, 0x70, 0x3C, 0x64, 0xA6, 0x91, 0x84, 0xF5, 0x1F, 0x98,
            0xA0, 0x31
        ]
    );
    assert_eq!(
        sector[0x7F8..0x800],
        [0x46, 0x94, 0x80, 0x0E, 0x67, 0x36, 0x65, 0xBC]
    );
}

// Bits 4 and 5 of byte 0x14 are the scramble flag; the others say nothing and are kept.
#[test]
fn either_flag_bit_marks_a_sector_and_both_are_cleared() {
    for flags in [0x00, 0x40, 0x80, 0xC0, 0x0F, 0x4F, 0x8F] {
        let mut sector = sector_of(0xAA, flags, 2048);
        descramble_sector(&KEY, &mut sector);
        assert!(sector == sector_of(0xAA, flags, 2048), "{flags:#04x}");
    }
    for flags in [0x10, 0x20, 0x30, 0xF0] {
        let mut sector = sector_of(0xAA, flags, 2048);
        descramble_sector(&KEY, &mut sector);
        assert_ne!(sector[0x80..], [0xAA; 1920], "{flags:#04x}");
        assert_eq!(sector[0x14], flags & 0xCF);
    }
}

#[test]
fn only_the_first_sector_of_a_longer_buffer_is_descrambled() {
    let mut buf = sector_of(0xAA, 0x30, 4096);
    let mut one = buf[..2048].to_vec();
    descramble_sector(&KEY, &mut buf);
    descramble_sector(&KEY, &mut one);
    assert!(buf[..2048] == one);
    assert!(buf[2048..] == [0xAA; 2048]);
}

// The eight-bytes-a-step keystream equals the bytewise one (`scramble_sector`) under many
// keys and seeds, over every byte of the body.
#[test]
fn word_keystream_matches_the_bytewise_cipher() {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()
    };
    for round in 0..2000 {
        let (k, s) = (next(), next());
        let key = match round {
            0 => [0; 5],
            1 => [0xFF; 5],
            _ => [k[0], k[1], k[2], k[3], k[4]],
        };
        let mut sector: Vec<u8> = (0..256).flat_map(|_| next()).collect();
        sector[0x14] = 0;
        sector[0x54..0x59].copy_from_slice(if round < 2 { &[0; 5] } else { &s[..5] });
        let plain = sector.clone();
        scramble_sector(&key, &mut sector);
        descramble_sector(&key, &mut sector);
        assert!(sector == plain, "key {key:02X?}, seed {:02X?}", &s[..5]);
    }
}
