use super::*;
use crate::consts::BD_SOURCE_PACKET_BYTES;

const TS_SYNC: u8 = 0x47;

#[test]
fn is_unit_aligned_relative_to_base() {
    // Aligned at the base and every 3 sectors above it; misaligned between.
    assert!(is_unit_aligned(100, 100), "base itself is aligned");
    assert!(is_unit_aligned(103, 100), "one unit past base is aligned");
    assert!(is_unit_aligned(106, 100));
    assert!(!is_unit_aligned(101, 100));
    assert!(!is_unit_aligned(102, 100));
    // Non-3-aligned base: alignment is RELATIVE to the base, not absolute.
    assert!(is_unit_aligned(101, 101), "non-3-aligned base is aligned");
    assert!(is_unit_aligned(104, 101));
    assert!(!is_unit_aligned(102, 101));
}

#[test]
fn is_unit_aligned_lba_below_base_is_well_defined() {
    // Latent-trap contract (rc.5.2 audit #5): if `lba < unit_base` the result must
    // be well-defined, NOT `wrapping_sub` underflow (2^32 ≡ 1 mod 3 falsely
    // reports alignment). `saturating_sub` clamps to 0, a unit boundary.
    assert!(
        is_unit_aligned(99, 100),
        "lba just below base must not wrap"
    );
    assert!(is_unit_aligned(98, 100));
    assert!(is_unit_aligned(0, 100));
    // The specific wrapping_sub trap value: unit_base - 1. With wrapping_sub
    // this is 0xFFFF_FFFF % 3 == 0 → falsely "aligned" by underflow; with
    // saturating_sub it is genuinely 0 → aligned, for the right reason.
    assert!(is_unit_aligned(u32::MAX, u32::MAX)); // base == lba, trivially aligned
    assert!(
        is_unit_aligned(0, u32::MAX),
        "max base, lba 0 must saturate to 0"
    );
}

#[test]
fn clear_unit_is_not_flagged_encrypted() {
    // `decrypt_unit` is PURE (applies the key unconditionally); "leave a clear
    // unit untouched" lives at the caller's gate. A clear TS unit (CPI bits
    // clear, syncs intact) must report NOT-encrypted so the caller skips decrypt_unit.
    let ts = crate::disc::ContentFormat::BdTs;
    let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
    let mut off = 4;
    while off < ALIGNED_UNIT_LEN {
        unit[off] = TS_SYNC;
        off += BD_SOURCE_PACKET_BYTES;
    }
    assert!(is_clean(&unit, crate::disc::ContentFormat::BdTs));
    assert!(
        !aacs_unit_encrypted(&unit, ts),
        "byte-0 CPI clear ⇒ not flagged encrypted"
    );
    assert!(
        !aacs_unit_needs_decrypt(&unit, ts),
        "a clear unit needs no decrypt ⇒ caller skips decrypt_unit"
    );
}

/// Flag `unit` encrypted and encrypt it, so [`decrypt_unit`] with the same key recovers it.
fn aacs_encrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) {
    unit[0] |= 0xC0;
    assert!(
        encrypt_unit(unit, unit_key),
        "a full-length unit must encrypt"
    );
}

/// Build a clear aligned unit with TS sync bytes at offset 4 + k*192.
fn clear_unit() -> Vec<u8> {
    let mut unit = vec![0u8; ALIGNED_UNIT_LEN];
    let mut off = 4;
    while off < ALIGNED_UNIT_LEN {
        unit[off] = TS_SYNC;
        off += BD_SOURCE_PACKET_BYTES;
    }
    unit
}

// A post-decrypt-looking unit for the BD-TS side of [`is_clean`]: `e` encrypted content
// packets (non-zero payload) starting at packet 1 (0 is skipped, its sync
// lives in the clear seed), `synced` of them carrying `0x47`; CPI set iff `cpi`.
fn decrypted_shape(e: usize, synced: usize, cpi: bool) -> Vec<u8> {
    let mut u = vec![0u8; ALIGNED_UNIT_LEN];
    for i in 0..e {
        let off = (i + 1) * BD_SOURCE_PACKET_BYTES; // packets 1.. (skip seed pkt 0)
        u[off + 5] = 0xAB; // non-zero payload => counted as content
        u[off + 4] = if i < synced { TS_SYNC } else { 0x80 };
    }
    if cpi {
        u[0] |= 0xC0;
    }
    u
}

#[test]
fn is_clean_dispatches_by_container_format() {
    use crate::aacs::hddvd::{PackCipher, encrypt_pack};
    use crate::aacs::test_util::{audio_pack, cpi, video_pack};
    use crate::disc::ContentFormat;
    let kt = [0x24u8; 16];
    let c = cpi(1, 9);
    let ps: Vec<u8> = [audio_pack(1), video_pack(2), audio_pack(3)].concat();
    assert!(
        is_clean(&ps, ContentFormat::MpegPs),
        "clean PS opens for MpegPs"
    );
    assert!(
        !is_clean(&ps, ContentFormat::BdTs),
        "PS content has no 0x47 TS syncs -> not clean as TS"
    );

    // A wrong key clears the flags but garbles bytes 128.. of every pack: rejected,
    // though every pack still starts `00 00 01 BA` (it is in the clear head).
    let mut wrong = ps.clone();
    for p in wrong.chunks_mut(SECTOR_BYTES) {
        encrypt_pack(p, &kt, &c);
        PackCipher::new(&[0x25; 16]).decrypt(p, &c);
        assert_eq!(p[..4], [0x00, 0x00, 0x01, 0xBA]);
    }
    assert!(
        !is_clean(&wrong, ContentFormat::MpegPs),
        "garbled encrypted packs -> wrong key rejected"
    );

    // A clean BD Transport-Stream unit opens for BdTs, not MpegPs.
    let ts = decrypted_shape(31, 31, false);
    assert!(
        is_clean(&ts, ContentFormat::BdTs),
        "clean TS opens for BdTs"
    );
    assert!(
        !is_clean(&ts, ContentFormat::MpegPs),
        "TS content has no `00 00 01 BA` packs -> not clean as PS"
    );
}

#[test]
fn ps_container_encrypt_detection_is_per_pack_and_idempotent() {
    use crate::aacs::hddvd::{PackCipher, encrypt_pack};
    use crate::aacs::test_util::{audio_pack, cpi, nav_pack, video_pack};
    use crate::disc::ContentFormat;
    let ps = ContentFormat::MpegPs;
    let kt = [0x24u8; 16];
    let c = cpi(1, 9);

    // An NV_PCK leads the unit: its byte 20 is the system header's rate_bound, so the
    // first pack alone says "clear" while the two packs after it are encrypted.
    let clear: Vec<u8> = [nav_pack(&c), audio_pack(1), video_pack(2)].concat();
    assert!(
        !aacs_unit_encrypted(&clear, ps),
        "no pack flagged => not encrypted"
    );
    let mut enc = clear.clone();
    for p in enc.chunks_mut(SECTOR_BYTES).skip(1) {
        encrypt_pack(p, &kt, &c);
    }
    assert_eq!(enc[..SECTOR_BYTES], clear[..SECTOR_BYTES]);
    assert!(
        aacs_unit_encrypted(&enc, ps),
        "a flagged later pack => encrypted"
    );
    assert!(aacs_unit_needs_decrypt(&enc, ps));
    // Only the last pack encrypted, cut short: the fragment still reads encrypted.
    let mut tail = clear.clone();
    encrypt_pack(&mut tail[2 * SECTOR_BYTES..], &kt, &c);
    assert!(aacs_unit_seed_encrypted(&tail[..2 * SECTOR_BYTES + 21], ps));
    assert!(!aacs_unit_seed_encrypted(
        &tail[..2 * SECTOR_BYTES + 20],
        ps
    ));

    // Decrypted: the flags are cleared and the payload checks out (idempotent).
    let mut dec = enc.clone();
    for p in dec.chunks_mut(SECTOR_BYTES).skip(1) {
        PackCipher::new(&kt).decrypt(p, &c);
    }
    assert_eq!(dec, clear);
    assert!(!aacs_unit_encrypted(&dec, ps));
    assert!(!aacs_unit_needs_decrypt(&dec, ps));
}

// ── CPI gate: the authoritative encrypted-vs-clear decision ────────────

#[test]
fn cpi_gate_set_flag_decrypts_and_needs_decrypt_is_idempotent() {
    // A CPI-set encrypted unit decrypts with the right key. CPI lives in the
    // plaintext header, so `aacs_unit_encrypted` stays true after decryption, but
    // `aacs_unit_needs_decrypt` flips false (syncs restored) — re-decrypt is idempotent.
    let ts = crate::disc::ContentFormat::BdTs;
    let key = [0x5au8; 16];
    let mut unit = clear_unit();
    aacs_encrypt_unit(&mut unit, &key); // sets CPI + scrambles body
    assert!(aacs_unit_encrypted(&unit, ts), "CPI set");
    assert!(
        aacs_unit_needs_decrypt(&unit, ts),
        "flagged + still scrambled"
    );

    decrypt_unit(&mut unit, &key);
    assert!(
        aacs_unit_encrypted(&unit, ts),
        "CPI bits live in the preserved header ⇒ still set post-decrypt"
    );
    assert!(
        !aacs_unit_needs_decrypt(&unit, ts),
        "syncs restored ⇒ no further decrypt attempt (idempotent re-decrypt)"
    );
}

// The CPI clear is BD-TS only: an HD DVD program-stream unit has no TP_extra_header and
// its byte 0 of each 192-byte stride is payload.
#[test]
fn clear_copy_permission_indicator_masks_bdts_and_leaves_mpegps_alone() {
    let before = vec![0xFFu8; ALIGNED_UNIT_LEN];
    let mut ps = before.clone();
    clear_copy_permission_indicator(&mut ps, crate::disc::ContentFormat::MpegPs);
    assert_eq!(ps, before);
    let mut ts = before.clone();
    clear_copy_permission_indicator(&mut ts, crate::disc::ContentFormat::BdTs);
    for (i, b) in ts.iter().enumerate() {
        let want = if i % BD_SOURCE_PACKET_BYTES == 0 {
            0x3F
        } else {
            0xFF
        };
        assert_eq!(*b, want, "byte {i}");
    }
}

/// The MpegPs (HD-DVD `.evo`) side reads `PES_scrambling_control` from the PES header,
/// and a fragment too short to hold it reads clear rather than panic.
#[test]
fn aacs_unit_seed_encrypted_reads_the_ps_scramble_flag_or_says_clear() {
    use crate::aacs::test_util::video_pack;
    use crate::disc::ContentFormat::MpegPs;

    let mut frag = video_pack(1)[..21].to_vec();
    assert!(!aacs_unit_seed_encrypted(&frag, MpegPs), "flag bits zero");
    frag[20] |= 0x10;
    assert!(aacs_unit_seed_encrypted(&frag, MpegPs), "flag bits 01");
    // Bits outside the mask are not the scrambling control.
    frag[20] = 0x80 | 0x0F;
    assert!(!aacs_unit_seed_encrypted(&frag, MpegPs), "outside the mask");
    frag[20] |= 0x10;
    // A fragment that stops short of the flag byte is not classifiable.
    assert!(!aacs_unit_seed_encrypted(&frag[..20], MpegPs));
}

#[cfg(feature = "keyproof")]
#[test]
fn unit_key_opens_answers_only_for_a_provable_encrypted_bd_ts_unit() {
    use crate::disc::ContentFormat::{BdTs, MpegPs};
    let right = [0x5Au8; 16];
    let mut enc = clear_unit();
    for (i, b) in enc.iter_mut().enumerate() {
        if i % BD_SOURCE_PACKET_BYTES > 4 {
            *b = (i as u8).wrapping_mul(7) | 1;
        }
    }
    aacs_encrypt_unit(&mut enc, &right);
    assert!(unit_key_opens(&enc, &right, BdTs));
    for n in 0..64u8 {
        assert!(!unit_key_opens(&enc, &[n; 16], BdTs), "wrong key {n}");
    }
    assert!(
        !unit_key_opens(&enc, &right, MpegPs),
        "only BD-TS is answered"
    );
    let mut clear_flag = enc.clone();
    clear_flag[0] &= 0x3F;
    assert!(!unit_key_opens(&clear_flag, &right, BdTs), "a clear unit");
    for len in [0, 383, ALIGNED_UNIT_LEN - 1] {
        assert!(!unit_key_opens(&enc[..len], &right, BdTs), "{len} bytes");
    }
    let mut zero = vec![0u8; ALIGNED_UNIT_LEN];
    zero[0] = 0xC0;
    assert!(
        !unit_key_opens(&zero, &right, BdTs),
        "no content proves nothing"
    );
    // Three content packets, the rest zero-ciphertext padding: too little to prove a key.
    let mut thin = enc.clone();
    thin[4 * BD_SOURCE_PACKET_BYTES..].fill(0);
    assert!(
        !unit_key_opens(&thin, &right, BdTs),
        "below the proof floor"
    );
}
