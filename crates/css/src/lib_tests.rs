use super::*;
use crate::test_util::{
    RECRACK_ATTEMPTS, checkable_sectors, crackable_sector, dvd_pack_header,
    false_positive_scrambled_pack,
};

// A crib mismatch whose re-crack fails keeps the CACHED key and descrambles with it — it
// does NOT fail the rip (a crib false positive, not a stale key).
#[test]
fn a_crib_false_positive_keeps_the_cached_key_rather_than_failing() {
    let mut sector = false_positive_scrambled_pack();
    assert!(
        is_scrambled_pack(&sector),
        "fixture must be a real scrambled pack, or descramble_region skips it"
    );
    assert!(
        keyless::attack_crib(&sector).is_some(),
        "fixture must yield a crib, or the mismatch branch is never entered"
    );
    assert!(
        keyless::crack_title_key(&sector).is_none(),
        "fixture must be uncrackable, or the failure branch is never entered"
    );
    let key_before = [0xAAu8; 5];
    let mut key = key_before;
    RECRACK_ATTEMPTS.with(|c| c.set(0));
    descramble_region(&mut sector, &mut key);
    assert_eq!(
        RECRACK_ATTEMPTS.with(|c| c.get()),
        1,
        "the sector must reach the failed re-crack, not be skipped"
    );
    assert_eq!(
        sector[0x14] & 0x30,
        0,
        "the cached key must still be applied"
    );

    assert_eq!(
        key, key_before,
        "a failed re-crack must leave the cached key in place — it is still \
             the best evidence, and overwriting it would poison every later sector"
    );
}

// L101: a VOB region full of crib-false-positive sectors must pay for the
// expensive re-crack at most once every RECRACK_RETRY_EVERY sectors, not
// once per sector — each sector within a suppressed window re-uses the
// "still stale-looking, still no new key" verdict instead of re-running
// the keyless attack.
#[test]
fn a_run_of_crib_false_positives_recracks_at_a_bounded_rate() {
    let sector = false_positive_scrambled_pack();
    assert!(
        is_scrambled_pack(&sector),
        "fixture must gate into the loop"
    );
    assert!(keyless::attack_crib(&sector).is_some());
    assert!(keyless::crack_title_key(&sector).is_none());

    const RUN: usize = 50;
    let mut buf = Vec::with_capacity(RUN * 2048);
    for _ in 0..RUN {
        buf.extend_from_slice(&sector);
    }
    RECRACK_ATTEMPTS.with(|c| c.set(0));
    let mut key = [0xAAu8; 5];
    descramble_region(&mut buf, &mut key);
    let attempts = RECRACK_ATTEMPTS.with(|c| c.get());
    // One attempt on the first mismatch, then one more every
    // RECRACK_RETRY_EVERY sectors thereafter.
    // And two more when the buffer ends.
    let expected = (RUN as u32 - 1) / RECRACK_RETRY_EVERY + 1 + 2;
    assert_eq!(
        attempts, expected as usize,
        "expected {expected} re-crack attempts for {RUN} sectors of the same \
             false-positive pattern (bounded retry), got {attempts}"
    );
}

// A GENUINE key change right after a false-positive run must still be
// picked up before the call ends, not ridden out on the stale cached key.
#[test]
fn a_genuine_key_change_after_a_false_positive_run_is_still_picked_up() {
    let fp_sector = false_positive_scrambled_pack();
    const FALSE_POSITIVE_RUN: usize = 5;
    assert!(
        (FALSE_POSITIVE_RUN as u32) < RECRACK_RETRY_EVERY,
        "the false-positive run must end well before a periodic retry fires on its own"
    );

    let new_key = [0x11, 0x22, 0x33, 0x44, 0x55];
    let seed = [0x00, 0xFF, 0x80, 0x7F, 0x01];
    let real_sector = crackable_sector(&new_key, &seed, 5);
    assert!(is_scrambled_pack(&real_sector));
    assert!(keyless::attack_crib(&real_sector).is_some());
    // Expected plaintext for the real sector, independent of descramble_region:
    // descrambling with the key it was actually scrambled with.
    let mut expected_plain = real_sector.clone();
    lfsr::descramble_sector(&new_key, &mut expected_plain);

    // Enough real sectors that a periodic retry must land inside this run,
    // even though the run does not start on a retry boundary.
    const REAL_RUN: usize = 20;
    let mut buf = Vec::with_capacity((FALSE_POSITIVE_RUN + REAL_RUN) * 2048);
    for _ in 0..FALSE_POSITIVE_RUN {
        buf.extend_from_slice(&fp_sector);
    }
    for _ in 0..REAL_RUN {
        buf.extend_from_slice(&real_sector);
    }

    // Cached key is neither the false-positive fixture's nor the real
    // sector's — every sector mismatches until the real key is recovered.
    let mut key = [0xAAu8; 5];
    descramble_region(&mut buf, &mut key);

    assert_eq!(
        key, new_key,
        "the genuine key change after the false-positive run must be adopted \
             within the same call, not ridden out on the stale cached key"
    );
    for (i, sect) in buf[FALSE_POSITIVE_RUN * 2048..].chunks(2048).enumerate() {
        assert!(sect == &expected_plain[..], "real sector {i} is garbled");
    }
}

// Length guards on untrusted regions: a short buffer or trailing partial chunk must be
// skipped, never indexed (a panic here would abort the rip).
#[test]
fn short_buffers_are_not_scrambled_packs_and_do_not_panic() {
    let pack = false_positive_scrambled_pack();
    for len in [0, 1, 0x14, 0x15, 1024, 2047] {
        assert!(!is_scrambled_pack(&pack[..len]), "len {len}");
        assert!(scrambled_at(&pack[..len]).is_none(), "len {len}");
    }
}

#[test]
fn descramble_region_leaves_a_trailing_partial_chunk_alone() {
    let pack = false_positive_scrambled_pack();
    let mut buf = pack.to_vec();
    buf.extend_from_slice(&pack[..1500]);
    let tail = buf[2048..].to_vec();
    let mut key = [0xAAu8; 5];
    descramble_region(&mut buf, &mut key);
    assert_eq!(
        buf[2048..],
        tail[..],
        "a partial trailing chunk is left as is"
    );
    assert_eq!(buf[0x14] & 0x30, 0, "the whole pack before it is processed");
    let mut short = pack[..1500].to_vec();
    let before = short.clone();
    descramble_region(&mut short, &mut key);
    assert_eq!(short, before);
}

// B2: an 11172-1 pack (12 bytes, '0010') puts a packet's length and PTS at 0x11/0x14,
// and a stuffed 13818-1 pack header moves the PES there: neither is scramble evidence.
#[test]
fn is_scrambled_pack_only_reads_an_unstuffed_13818_pack() {
    // An ISO/IEC 11172-1 packet: STD buffer '01' at 0x12, then '0010' + PTS at 0x14.
    let mut s = vec![0u8; 2048];
    s[..12].copy_from_slice(&[0, 0, 1, 0xBA, 0x21, 0, 1, 0, 1, 0x80, 0x1B, 0x83]);
    s[12..16].copy_from_slice(&[0, 0, 1, 0xE0]);
    s[16..18].copy_from_slice(&2030u16.to_be_bytes());
    s[18..20].copy_from_slice(&[0x60, 46]);
    s[20] = 0x21;
    assert!(!is_scrambled_pack(&s), "an 11172-1 pack");
    // A 13818-1 pack with pack_stuffing_length 3 (0x14 = stream_id) and 1 (0x14 =
    // PES_packet_length low byte).
    for stuffing in [3usize, 1] {
        let mut s = vec![0xFFu8; 2048];
        s[..4].copy_from_slice(&PACK_START);
        s[4] = 0x44;
        s[13] = 0xF8 | stuffing as u8;
        let at = 14 + stuffing;
        s[at..at + 4].copy_from_slice(&[0, 0, 1, 0xE0]);
        s[at + 4..at + 6].copy_from_slice(&0x07EBu16.to_be_bytes());
        s[at + 6] = 0x81;
        assert!(
            scrambled_at(&s).is_none(),
            "pack_stuffing_length {stuffing}"
        );
    }
}

// A pack of `lead` (a packet with no PES header) then one video PES whose flags byte is
// `flags`: the offset of that byte, and the pack.
fn pack_after(lead: &[u8], flags: u8) -> (usize, Vec<u8>) {
    let mut s = vec![0u8; 2048];
    s[..14].copy_from_slice(&[0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 0, 0, 3, 0xF8]);
    s[14..14 + lead.len()].copy_from_slice(lead);
    let pes = 14 + lead.len();
    s[pes..pes + 4].copy_from_slice(&[0, 0, 1, 0xE0]);
    let len = (2048 - pes - 6) as u16;
    s[pes + 4..pes + 6].copy_from_slice(&len.to_be_bytes());
    s[pes + 6] = flags;
    (pes + 6, s)
}

// B-1: a pack that begins with a program stream map (no PES header, MS-31) is judged by
// the PES after it: clear stays clear, scrambled is found at its own flags byte.
#[test]
fn a_map_first_pack_is_judged_by_the_pes_after_it() {
    // A PSM whose byte at 0x14 (current_next_indicator, version) reads as "scrambled".
    let psm = [0, 0, 1, 0xBC, 0, 10, 0xE0, 0xFF, 0, 0, 0, 0, 0, 0, 0, 0];
    let (_, clear) = pack_after(&psm, 0x81);
    assert_eq!(scrambled_at(&clear), None, "clear");
    let (at, scrambled) = pack_after(&psm, 0x91);
    assert_eq!(scrambled_at(&scrambled), Some(at), "scrambled");
    // Every stream_id with no PES header (MS-31), and the system header, is walked past.
    for id in [0xBB, 0xBC, 0xBE, 0xBF, 0xF0, 0xF1, 0xF2, 0xF8, 0xFF] {
        let lead = [0, 0, 1, id, 0, 4, 0xB0, 0xB0, 0xB0, 0xB0];
        assert_eq!(scrambled_at(&pack_after(&lead, 0x81).1), None, "{id:#x}");
    }
}

// One pack test on every path: a stuffed 13818-1 pack (DVD-Video never stuffs) is judged
// by the PES its stuffing points at, and descrambled with that PES's own flags.
#[test]
fn a_stuffed_scrambled_pack_is_descrambled_by_its_own_flags() {
    let mut pack: Vec<u8> = (0..2048u32)
        .map(|i| (i as u8).wrapping_mul(29).wrapping_add(3))
        .collect();
    dvd_pack_header(&mut pack, 0xE0);
    pack[0x0D] = 0xF8 | 1; // pack_stuffing_length 1
    pack[0x0E] = 0xFF;
    pack[0x0F..0x13].copy_from_slice(&[0, 0, 1, 0xE0]);
    pack[0x13..0x15].copy_from_slice(&0x07EBu16.to_be_bytes());
    pack[0x15] = 0xB0;
    assert_eq!(scrambled_at(&pack), Some(0x15));
    let before = pack.clone();
    descramble_region(&mut pack, &mut [0x42, 0x13, 0x37, 0xBE, 0xEF]);
    assert_ne!(
        pack[0x80..],
        before[0x80..],
        "descrambled, not passed through"
    );
    assert_eq!(
        (pack[0x14], pack[0x15]),
        (before[0x14], 0x80),
        "its own flags cleared"
    );
}

// Fix 3 hardening: `is_scrambled_pack` requires BOTH the pack-start code
// AND the 0x14 bits, so a stub with stray 0x14 bits but no pack-start
// isn't scramble evidence (else a clear title reports E7023).
#[test]
fn is_scrambled_pack_requires_pack_start_signature() {
    let mut s = vec![0u8; 2048];
    s[0x14] = 0x30; // scramble bits set, but no pack-start at 0x00
    assert!(
        !is_scrambled_pack(&s),
        "0x14 bits without the MPEG-PS pack-start must NOT count as a scrambled pack"
    );
    // A near-miss pack-start (wrong final byte) is still rejected.
    s[0x00..0x04].copy_from_slice(&[0x00, 0x00, 0x01, 0xBB]);
    assert!(
        !is_scrambled_pack(&s),
        "a wrong pack-start byte must not qualify"
    );
    // The real signature flips it to a scrambled pack.
    dvd_pack_header(&mut s, 0xE0);
    assert!(
        is_scrambled_pack(&s),
        "valid pack-start + 0x14 bits → scrambled pack"
    );
}

// Detection fix: a pack led by a system header, padding or nav packet (an `.evo` RDI pack
// is 0xBF) is not scramble evidence, whatever its 0x14 holds; an ES pack still is.
#[test]
fn is_scrambled_pack_excludes_nav_and_structural_stream_ids() {
    const SYSTEM_HEADER: u8 = 0xBB;
    const PRIVATE_STREAM_1: u8 = 0xBD;
    const PADDING_STREAM: u8 = 0xBE;
    const PRIVATE_STREAM_2: u8 = 0xBF;
    const VIDEO: u8 = 0xE0;
    const VIDEO_MAX: u8 = 0xEF;
    let mut s = vec![0u8; 2048];
    s[0x14] = 0x30;
    for excluded in [SYSTEM_HEADER, PADDING_STREAM, PRIVATE_STREAM_2] {
        dvd_pack_header(&mut s, excluded);
        assert!(!is_scrambled_pack(&s), "stream_id {excluded:#04x}");
    }
    for scramblable in [VIDEO, VIDEO_MAX, PRIVATE_STREAM_1, 0xE2] {
        dvd_pack_header(&mut s, scramblable);
        assert!(is_scrambled_pack(&s), "stream_id {scramblable:#04x}");
    }
}

// The PUBLIC per-sector entry point must also refuse a non-pack sector (a real VIDEO_TS.IFO
// sector with 0x14 bits set but no pack-start), matching the region-level guard.
#[test]
fn descramble_sector_refuses_a_non_pack_sector() {
    let mut ifo_like = vec![0u8; 2048];
    for (i, b) in ifo_like.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(37).wrapping_add(11);
    }
    ifo_like[0x00..0x04].copy_from_slice(&[0x00, 0x26, 0x00, 0x00]); // not a pack
    ifo_like[0x14] = 0x15; // flag bits set — the trap
    assert!(!is_scrambled_pack(&ifo_like));

    let pristine = ifo_like.clone();
    descramble_sector(&[0x42, 0x13, 0x37, 0xBE, 0xEF], &mut ifo_like);
    assert_eq!(
        ifo_like, pristine,
        "a non-pack sector must survive byte-identical through the public API"
    );
}

#[test]
fn descramble_region_leaves_a_non_pack_sector_alone_even_with_the_flag_set() {
    let mut ifo_like = vec![0u8; 2048];
    for (i, b) in ifo_like.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(37).wrapping_add(11);
    }
    ifo_like[0x00..0x04].copy_from_slice(&[0x00, 0x26, 0x00, 0x00]); // not a pack
    ifo_like[0x14] = 0x15; // bits 4-5 set: reads as "scrambled" to the raw test
    assert!(!is_scrambled_pack(&ifo_like));

    let pristine = ifo_like.clone();
    let mut key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    descramble_region(&mut ifo_like, &mut key);

    assert_eq!(
        ifo_like, pristine,
        "a non-pack sector must survive byte-identical — descrambling it \
             corrupts the very structures that enumerate titles"
    );
}

/// The other half of the contract: the guard must not cost coverage of
/// sectors that genuinely ARE scrambled VOB data.
#[test]
fn descramble_region_still_descrambles_a_real_scrambled_pack() {
    let mut pack = vec![0u8; 2048];
    for (i, b) in pack.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(29).wrapping_add(3);
    }
    pack[0x14] = 0x30;
    dvd_pack_header(&mut pack, 0xE0);
    assert!(is_scrambled_pack(&pack));

    let scrambled = pack.clone();
    let mut key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    descramble_region(&mut pack, &mut key);

    assert_ne!(
        pack[0x80..],
        scrambled[0x80..],
        "the encrypted region of a real pack must actually be transformed"
    );
    assert_eq!(
        (pack[0x14] >> 4) & 0x03,
        0,
        "the scrambling-control bits must be cleared once descrambled"
    );
    assert_eq!(
        pack[0x15..0x80],
        scrambled[0x15..0x80],
        "CSS only scrambles from 0x80 on; the rest of the header, byte 0x14 \
             aside, must be untouched"
    );
    assert_eq!(pack[..0x14], scrambled[..0x14]);
}

// Crib-less packs descramble under the key in force at their place, and a cribbed pack
// re-cracks in order.
#[test]
fn a_large_descramble_keeps_each_packs_key_in_read_order() {
    let key_a = [0x0A, 0x1B, 0x2C, 0x3D, 0x4E];
    let key_b = [0x11, 0x22, 0x33, 0x44, 0x55];
    let (wire_a, plain_a) = checkable_sectors(&key_a, 150, 7);
    let (wire_b, plain_b) = checkable_sectors(&key_b, 150, 9);
    let switch = crackable_sector(&key_b, &[0x00, 0xFF, 0x80, 0x7F, 0x01], 5);
    let mut switch_plain = switch.clone();
    lfsr::descramble_sector(&key_b, &mut switch_plain);
    let ifo_like = {
        let mut s = vec![0x5Au8; 2048];
        s[0x14] = 0x30;
        s
    };
    let mut buf = Vec::new();
    let mut want = Vec::new();
    for (w, p) in [
        (&wire_a, &plain_a),
        (&ifo_like, &ifo_like),
        (&switch, &switch_plain),
        (&wire_b, &plain_b),
    ] {
        buf.extend_from_slice(w);
        want.extend_from_slice(p);
    }
    buf.extend_from_slice(&[0xC3; 100]);
    want.extend_from_slice(&[0xC3; 100]);
    RECRACK_ATTEMPTS.with(|c| c.set(0));
    let mut key = key_a;
    descramble_region(&mut buf, &mut key);
    assert_eq!(key, key_b, "the key change is adopted");
    assert_eq!(RECRACK_ATTEMPTS.with(|c| c.get()), 1, "one re-crack");
    for (i, (g, w)) in buf.chunks(2048).zip(want.chunks(2048)).enumerate() {
        assert!(g == w, "sector {i}");
    }
}

// Below the pool threshold the same packs take the serial path, with the same result.
#[test]
fn a_small_buffer_descrambles_serially_with_the_same_result() {
    let key = [0x21, 0x43, 0x65, 0x87, 0xA9];
    let (mut wire, plain) = checkable_sectors(&key, 20, 3);
    let mut k = key;
    descramble_region(&mut wire, &mut k);
    assert!(wire == plain);
    assert_eq!(k, key);
}

#[test]
fn a_stuffed_pack_is_cracked_at_its_own_flags() {
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let mut wire = vec![0u8; 2048];
    dvd_pack_header(&mut wire, 0xE0);
    wire[0x0D] = 0xF9; // pack_stuffing_length 1
    wire[0x0E] = 0xFF;
    wire[0x0F..0x13].copy_from_slice(&[0, 0, 1, 0xE0]);
    wire[0x13..0x15].copy_from_slice(&[0x07, 0xC0]); // byte 0x14 has no scramble bits
    wire[0x15] = 0x80;
    wire[0x54..0x59].copy_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55]);
    for (i, b) in wire.iter_mut().enumerate().skip(0x59) {
        *b = (i % 4) as u8;
    }
    with_flags_at_0x14(&mut wire, 0x15, |s| lfsr::scramble_sector(&key, s));
    assert_eq!(scrambled_at(&wire), Some(0x15));
    assert_eq!(crack_buffer(&wire), Some(Some(key)));
    assert_eq!(crack_title_key(&wire), Some(key));
}

#[test]
fn flags_past_the_clear_header_are_not_judged() {
    // A padding packet of `len` bytes ahead of the scrambled PES.
    let lead = |len: usize| {
        let mut p = vec![0xFF; len];
        p[..4].copy_from_slice(&[0, 0, 1, 0xBE]);
        p[4..6].copy_from_slice(&((len - 6) as u16).to_be_bytes());
        p
    };
    assert_eq!(scrambled_at(&pack_after(&lead(107), 0xB0).1), Some(0x7F));
    assert_eq!(scrambled_at(&pack_after(&lead(108), 0xB0).1), None);
}

// The key changes behind a crib false positive, too close to the buffer's end for a periodic
// retry.
#[test]
fn a_key_change_at_the_end_of_a_buffer_is_picked_up() {
    let new_key = [0x11, 0x22, 0x33, 0x44, 0x55];
    let seed = [0x00, 0xFF, 0x80, 0x7F, 0x01];
    let real = crackable_sector(&new_key, &seed, 5);
    let mut real_plain = real.clone();
    lfsr::descramble_sector(&new_key, &mut real_plain);
    let (last, last_plain) = checkable_sectors(&new_key, 1, 3);

    let mut buf = false_positive_scrambled_pack().to_vec();
    for _ in 0..3 {
        buf.extend_from_slice(&real);
    }
    buf.extend_from_slice(&last);
    let mut key = [0xAAu8; 5];
    descramble_region(&mut buf, &mut key);

    assert_eq!(key, new_key);
    let plain = [real_plain.repeat(3), last_plain].concat();
    assert!(
        buf[2048..] == plain,
        "packs after the key change are garbled"
    );
}
