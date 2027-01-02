//! Synthetic packs and work counters for tests. Needs the feature `test-util`.

use crate::{PACK_START, keyless, lfsr, scrambled_at};

thread_local! {
    /// How many times [`crate::descramble_region`] looked for a new key on this thread. Pins a
    /// bound on the work: a run of false cribs costs one search in every 16 packs.
    pub static RECRACK_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Searches for the key of one pack on this thread, but for those [`crate::descramble_region`]
    /// does before the end of its buffer.
    pub static CRIB_SEARCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Runs of [`crate::crack_key_scan`] on this thread.
    pub static CRACK_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Test fixture: the DVD-Video pack layout every real VOB sector has (13818-1 pack header, no
/// stuffing, a `stream_id` PES at 0x0E with MPEG-2 flags at 0x14), keeping its scramble bits.
pub fn dvd_pack_header(sector: &mut [u8], stream_id: u8) {
    sector[..4].copy_from_slice(&PACK_START);
    sector[4] = 0x44;
    sector[0x0D] = 0xF8;
    sector[0x0E..0x11].copy_from_slice(&[0, 0, 1]);
    sector[0x11] = stream_id;
    sector[0x12..0x14].copy_from_slice(&0x07ECu16.to_be_bytes());
    sector[0x14] = 0x80 | (sector[0x14] & 0x30);
}

/// Test fixture: `pack` with a PES length that is wrong, as an encoder may leave it: no packet
/// follows at byte `end`.
pub fn with_pes_end(mut pack: Vec<u8>, end: u16) -> Vec<u8> {
    pack[0x12..0x14].copy_from_slice(&(end - 0x14).to_be_bytes());
    pack
}

/// Test fixture: `n` crib-less scrambled packs whose plaintext carries the structure a key can
/// be verified against, as `(wire, plain)`. Even packs are MPEG-2 video (aligned PES opening
/// with a sequence header, a picture and a slice start code past 0x80, a padding packet at
/// 0x700); odd packs are AC-3 (substream header pointing at a `0B 77` frame at 0x300). Every
/// other byte is non-zero noise from `seed`, so no stray start code or periodic run appears.
pub fn checkable_sectors(key: &[u8; 5], n: usize, seed: u32) -> (Vec<u8>, Vec<u8>) {
    let mut state = seed.wrapping_mul(2_654_435_761).max(1);
    let mut noise = move || loop {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        let b = (state >> 7) as u8;
        if b != 0 {
            return b;
        }
    };
    let (mut wire, mut plain) = (Vec::new(), Vec::new());
    for i in 0..n {
        let mut s = vec![0u8; 2048];
        s.iter_mut().for_each(|b| *b = noise());
        s[0x14] = 0;
        let video = i % 2 == 0;
        dvd_pack_header(&mut s, if video { 0xE0 } else { 0xBD });
        s[0x15..0x17].fill(0); // no PTS/DTS, empty header: payload at 0x17
        if video {
            s[0x14] |= 0x04; // data_alignment_indicator
            s[0x12..0x14].copy_from_slice(&(0x700u16 - 0x14).to_be_bytes());
            s[0x17..0x1B].copy_from_slice(&[0, 0, 1, 0xB3]);
            s[0x200..0x204].copy_from_slice(&[0, 0, 1, 0x00]);
            s[0x400..0x404].copy_from_slice(&[0, 0, 1, 0x01]);
            s[0x700..0x704].copy_from_slice(&[0, 0, 1, 0xBE]);
            s[0x704..0x706].copy_from_slice(&(0x800u16 - 0x706).to_be_bytes());
            s[0x706..].fill(0xFF);
        } else {
            s[0x17..0x1B].copy_from_slice(&[0x80, 0x01, 0x02, 0xE6]); // AU at 0x1A + 0x2E6
            s[0x300..0x302].copy_from_slice(&[0x0B, 0x77]);
        }
        let mut w = s.clone();
        lfsr::scramble_sector(key, &mut w);
        assert!(scrambled_at(&w).is_some());
        assert!(
            keyless::attack_crib(&w).is_none(),
            "fixture pack {i} has a crib"
        );
        wire.extend_from_slice(&w);
        plain.extend_from_slice(&s);
    }
    (wire, plain)
}

/// A genuine scrambled pack whose crib is false: no key gives it.
pub fn false_positive_scrambled_pack() -> [u8; 2048] {
    let mut sector = [0u8; 2048];
    sector[0x14] = 0x30;
    dvd_pack_header(&mut sector, 0xBD);
    for (i, b) in sector.iter_mut().enumerate().take(0x80).skip(0x20) {
        *b = (i % 4) as u8;
    }
    for (i, b) in sector.iter_mut().enumerate().skip(0x80) {
        *b = ((i * 37 + 11) % 251) as u8;
    }
    sector
}

/// A crackable scrambled sector for `(title_key, seed)`: the
/// cleartext header carries a periodic run continuing into the
/// encrypted region, giving `keyless::crack_title_key` a crib.
pub fn crackable_sector(title_key: &[u8; 5], seed: &[u8; 5], period: usize) -> Vec<u8> {
    const RUN_START: usize = 0x59;
    const SEED_OFFSET: usize = 0x54;
    let mut plaintext = vec![0u8; 2048];
    plaintext[0x14] = 0x10; // scramble flag
    dvd_pack_header(&mut plaintext, 0xE0);
    let pat: Vec<u8> = (0..period)
        .map(|k| (0xA0u8.wrapping_add(k as u8)) ^ 0x5A)
        .collect();
    for (i, b) in plaintext.iter_mut().enumerate().skip(RUN_START) {
        *b = pat[i % period];
    }
    plaintext[SEED_OFFSET..SEED_OFFSET + 5].copy_from_slice(seed);
    lfsr::scramble_sector(title_key, &mut plaintext);
    plaintext
}

/// One scrambled pack under `key` and its plaintext, with a crib that cracks, or with none and
/// nothing a key can be checked on, so that only a key kept from before opens it.
pub fn sector(key: &[u8; 5], crib: bool) -> (Vec<u8>, Vec<u8>) {
    let mut plain = vec![0; 2048];
    dvd_pack_header(&mut plain, 0xE0);
    plain[0x54..0x59].copy_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55]);
    for (i, byte) in plain.iter_mut().enumerate().skip(0x59) {
        *byte = if crib { (i % 4) as u8 } else { (i % 251) as u8 };
    }
    let mut wire = plain.clone();
    lfsr::scramble_sector(key, &mut wire);
    assert!(scrambled_at(&wire).is_some());
    assert_eq!(keyless::attack_crib(&wire).is_some(), crib);
    if crib {
        assert_eq!(keyless::crack_title_key(&wire), Some(*key));
    }
    (wire, plain)
}

/// A title VOB under `key`: one crib pack (so it cracks) then checkable packs.
pub fn title_vob(key: &[u8; 5], seed: u32) -> (Vec<u8>, Vec<u8>) {
    let (w, p) = sector(key, true);
    let (cw, cp) = checkable_sectors(key, 6, seed);
    ([w, cw].concat(), [p, cp].concat())
}

/// Four clear packs with stray scramble bits.
pub fn stray_packs() -> Vec<u8> {
    let (_, mut plain) = checkable_sectors(&[0x42, 0x13, 0x37, 0xBE, 0xEF], 4, 1);
    for pack in plain.chunks_mut(2048) {
        pack[0x14] |= 0x10;
    }
    plain
}
