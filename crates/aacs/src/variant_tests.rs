use super::*;
use crate::crypto::{AES_G_CALLS, KEY_EXPANSIONS, aesg3};
use crate::derive::calc_pk_from_dk;
use crate::test_util::{media_key_proof, mkb_record, sealed_media_key};
use MediaKeyVariantError::*;

// Made up, and not zero, so that a chain that forgets it fails.
const KEY_CORRECTION_DATA: [u8; 16] = [0x35; 16];

const SHIFT: u8 = 12;
const UV_DECOY: u32 = 0x0800;
const UV: u32 = 0x0400;

/// An MKB of AACS 2.1 with two slots. `dk` covers the second one; the first gives a key that does
/// not verify.
struct Planted {
    records: Vec<MkbRecord>,
    dk: DeviceKey,
    /// The Processing Key `dk` gives.
    kp: [u8; 16],
    km: [u8; 16],
    /// The C blocks of the two slots.
    c: [[u8; 16]; 2],
    /// The entries of the two slots in the `VARIANTS` table.
    variants: [u16; 2],
}

// Made by running the chain backwards. `kmp15` is the last byte of the Kmp of the second slot,
// which has the two bits that ask for more than the chain does.
fn planted(kmp15: u8) -> Planted {
    let key = [0x1E; 16];
    let kp = aesg3(&key, 1);
    // Bit 0x04 of byte 14 is clear and set in UV, so that an OR in place of the XOR shows.
    let km = [0xB0; 16];
    let nonce = [0x50; 16];

    let (mut kmp0, mut kmp) = ([0x17; 16], [0x42; 16]);
    (kmp0[15], kmp[15]) = (0x40, kmp15);
    let c = [
        sealed_media_key(&kp, &kmp0, UV_DECOY),
        sealed_media_key(&kp, &kmp, UV),
    ];
    let kpnew = std::array::from_fn(|i| kmp[i] ^ KEY_CORRECTION_DATA[i]);
    // The right entry is the third.
    let vkd = [[0x9A; 16], [0x6B; 16], sealed_media_key(&kpnew, &km, UV)];
    let kvn = aes_g(&kp, &nonce);
    let kvn = u16::from_be_bytes([kvn[14], kvn[15]]);
    let variants = [kvn, kvn ^ 2];

    let mut slots = Vec::new();
    for uv in [UV_DECOY, UV] {
        slots.push(SHIFT);
        slots.extend(uv.to_be_bytes());
    }
    let table = variants.map(u16::to_be_bytes).concat();
    let mkb = [
        mkb_record(0x10, &[0x48, 0x14, 0x10, 0x03, 0, 0, 0, 77]),
        mkb_record(REC_SUBSET_DIFFERENCE, &slots),
        mkb_record(REC_MEDIA_KEY_VARIANT_DATA, c.as_flattened()),
        mkb_record(0x86, &media_key_proof(&km)),
        mkb_record(REC_VARIANT_DATA_AND_NONCE, &[&table[..], &nonce].concat()),
        mkb_record(REC_VKD_TABLE, vkd.as_flattened()),
    ];
    Planted {
        records: walk_mkb(&mkb.concat()),
        dk: DeviceKey {
            key,
            node: 0x0C00,
            uv: UV,
            u_mask_shift: SHIFT,
        },
        kp,
        km,
        c,
        variants,
    }
}

impl Planted {
    fn body(&mut self, kind: u8) -> &mut Vec<u8> {
        let mut records = self.records.iter_mut();
        &mut records.find(|r| r.rec_type == kind).expect("record").body
    }

    fn derive(&self) -> Result<[u8; 16], MediaKeyVariantError> {
        derive_media_key_variant(&self.records, &self.kp, &KEY_CORRECTION_DATA)
    }

    fn walk(&self, dk: &DeviceKey) -> Option<ProcessingKeyMatch> {
        walk_processing_key(&self.records, std::slice::from_ref(dk))
    }
}

#[test]
fn processing_key_match_debug_is_redacted() {
    let found = ProcessingKeyMatch {
        kp: [0xD5; 16],
        uv: 1,
        cvalue: [0xD5; 16],
        cvalue_index: 2,
    };
    let text = format!("{found:?}");
    assert!(!text.contains("213") && text.contains("redacted"), "{text}");
}

// These masks never meet. It returns all the same, with some key.
#[test]
fn calc_pk_from_dk_terminates_on_nonconvergent_mask() {
    calc_pk_from_dk(&[0x11; 16], 2, 0, 0xFFFF_FFFE);
}

#[test]
fn every_error_has_a_text_of_its_own() {
    let all = [
        NotVariantMkb,
        MkbIncomplete,
        ProcessingKeyUnavailable,
        SoftCorrectionRequired,
        OnlineChallengeRequired,
        VariantsTableUnavailable,
        VkdIndexOutOfRange,
        MediaKeyVerifyFailed,
    ];
    let texts: std::collections::HashSet<String> = all.iter().map(|e| e.to_string()).collect();
    assert_eq!(texts.len(), all.len());
}

#[test]
fn the_chain_gives_the_media_key_to_the_right_key_only() {
    let mut p = planted(0x40);
    assert_eq!(p.derive(), Ok(p.km));
    let without_correction = derive_media_key_variant(&p.records, &p.kp, &[0; 16]);
    assert_eq!(without_correction, Err(ProcessingKeyUnavailable));
    p.kp[0] ^= 1;
    assert!(p.derive().is_err());
}

#[test]
fn a_media_key_the_mkb_does_not_prove_is_refused() {
    let mut p = planted(0x40);
    p.body(0x86).fill(0);
    assert_eq!(p.derive(), Err(ProcessingKeyUnavailable));
}

#[test]
fn a_slot_that_asks_for_more_is_reported_as_such() {
    for (kmp15, error) in [
        (0x42, SoftCorrectionRequired),
        (0x44, OnlineChallengeRequired),
    ] {
        let p = planted(kmp15);
        assert_eq!(p.derive(), Err(error));
        let explicit = media_key_variant_from_kp(
            &p.kp,
            &p.c[1],
            UV,
            p.variants[1],
            &p.records,
            &[0; 16],
            &KEY_CORRECTION_DATA,
        );
        assert_eq!(explicit, Err(error));
    }
}

#[test]
fn either_variant_record_makes_a_variant_mkb_and_the_chain_needs_every_record() {
    let p = planted(0x40);
    let without = |kinds: &[u8]| {
        let mut records = p.records.clone();
        records.retain(|r| !kinds.contains(&r.rec_type));
        records
    };
    for (missing, error) in [
        (&[REC_VARIANT_DATA_AND_NONCE][..], MkbIncomplete),
        (&[REC_VKD_TABLE], MkbIncomplete),
        (&[REC_MEDIA_KEY_VARIANT_DATA], MkbIncomplete),
        (&[REC_SUBSET_DIFFERENCE], MkbIncomplete),
        (&[0x86], MkbIncomplete),
        (&[REC_VARIANT_DATA_AND_NONCE, REC_VKD_TABLE], NotVariantMkb),
    ] {
        let records = without(missing);
        assert_eq!(is_variant_mkb(&records), error != NotVariantMkb);
        let got = derive_media_key_variant(&records, &p.kp, &KEY_CORRECTION_DATA);
        assert_eq!(got, Err(error), "{missing:x?}");
    }
}

/// `0x07` is the index of the slots, never a table of C blocks: with no `0x0c`, C comes from
/// `0x05`.
#[test]
fn a_subset_difference_index_record_is_never_read_as_cvalues() {
    let mut p = planted(0x40);
    let at = p.records.iter().position(|r| r.rec_type == 0x0C);
    let at = at.expect("C blocks");
    let mut index = p.records[at].clone();
    index.rec_type = REC_SUBSET_DIFFERENCE_INDEX;
    index.body.fill(0xAB);
    p.records[at].rec_type = REC_MEDIA_KEY_DATA;
    p.records.insert(at, index);
    assert_eq!(p.derive(), Ok(p.km));
}

#[test]
fn a_variants_table_too_short_for_a_slot_is_reported_as_such() {
    let mut p = planted(0x40);
    p.body(REC_VARIANT_DATA_AND_NONCE).drain(..4);
    assert_eq!(p.derive(), Err(VariantsTableUnavailable));
}

#[test]
fn the_variants_table_ends_before_the_nonce() {
    let body = [&[0x12u8, 0x34, 0xAB, 0xCD, 0x00, 0xFF][..], &[0x77; 16]].concat();
    let records = walk_mkb(&mkb_record(0x2D, &body));
    let entries = [0, 1, 2, 3].map(|slot| variants_for_uv(&records, slot));
    assert_eq!(entries, [Some(0x1234), Some(0xABCD), Some(0x00FF), None]);
    assert_eq!(variant_nonce(&records), Some([0x77; 16]));
    assert_eq!(variant_nonce(&walk_mkb(&mkb_record(0x2D, &[1; 15]))), None);
}

#[test]
fn a_variant_key_table_holds_whole_entries() {
    let table = |len| variant_key_data(&walk_mkb(&mkb_record(0x2F, &vec![1; len]))).is_some();
    assert_eq!(
        [0, 10, 16, 40, 48].map(table),
        [false, false, true, false, true]
    );
}

// Neither a uv of 0, nor a shift past 31, nor what is left of a cut entry is a slot.
#[test]
fn only_whole_and_sound_entries_are_slots() {
    let body: [[u8; 5]; 4] = [
        [3, 0, 0, 0, 0],
        [32, 0, 0, 0, 5],
        [0x3F, 0, 0, 0, 6],
        [12, 0, 0, 4, 0],
    ];
    let body = [body.as_flattened(), &[12, 1, 1]].concat();
    let records = walk_mkb(&mkb_record(REC_SUBSET_DIFFERENCE, &body));
    assert_eq!(variant_uv_slots(&records), Some(vec![(0x0400, 3)]));
}

#[test]
fn explicit_inputs_give_the_media_key_and_the_volume_unique_key() {
    let p = planted(0x40);
    let vid: [u8; 16] = std::array::from_fn(|i| i as u8 * 0x11);
    let run = |c: &[u8; 16], uv, variants| {
        let correction = &KEY_CORRECTION_DATA;
        media_key_variant_from_kp(&p.kp, c, uv, variants, &p.records, &vid, correction)
    };
    let (c, variants) = (p.c[1], p.variants[1]);
    // `[C]` §3.2.5.2: Kvu = AES-G(Km, VID).
    assert_eq!(run(&c, UV, variants), Ok((p.km, aes_g(&p.km, &vid))));

    for bit in 0..128 {
        let wrong = (u128::from_be_bytes(c) ^ (1 << bit)).to_be_bytes();
        assert!(run(&wrong, UV, variants).is_err(), "bit {bit} of C");
    }
    for more in 1..=8 {
        assert!(run(&c, UV + more, variants).is_err(), "uv + {more}");
    }
    assert_eq!(run(&c, UV, variants ^ 2), Err(MediaKeyVerifyFailed));
    assert_eq!(run(&c, UV, variants ^ 0x8000), Err(VkdIndexOutOfRange));
}

#[test]
fn the_walk_returns_the_slot_a_device_key_covers() {
    let p = planted(0x40);
    let found = p.walk(&p.dk).expect("the second slot");
    assert_eq!((found.uv, found.cvalue_index), (UV, 1));
    assert_eq!((found.kp, found.cvalue), (p.kp, p.c[1]));
}

// `[C]` §3.2.4: each of the numbers of a device key must fit the slot.
#[test]
fn walk_processing_key_refuses_a_device_key_that_fails_the_subset_difference_gate() {
    let p = planted(0x40);
    for (what, node, uv, u_mask_shift) in [
        ("inside the subtree that is left out", 0x0400, UV, SHIFT),
        ("outside the subtree of the slot", 0x1C00, UV, SHIFT),
        ("another subtree", 0x0C00, UV, SHIFT - 1),
        ("a shift that would wrap around", 0x0C00, UV, SHIFT + 32),
        ("another position", 0x0C00, 0x0C00, SHIFT),
    ] {
        let dk = DeviceKey {
            key: p.dk.key,
            node,
            uv,
            u_mask_shift,
        };
        assert!(p.walk(&dk).is_none(), "{what}");
    }
}

#[test]
fn a_cvalue_table_shorter_than_the_matching_slot_is_not_sliced_past() {
    let mut p = planted(0x40);
    p.body(REC_MEDIA_KEY_VARIANT_DATA).truncate(16);
    assert!(p.walk(&p.dk).is_none());
    assert_eq!(p.derive(), Err(MkbIncomplete));
}

// In an MKB without variant records the key of a slot must verify, here and now.
#[test]
fn without_variant_records_the_walk_checks_the_media_key() {
    let mut p = planted(0x40);
    p.records
        .retain(|r| !matches!(r.rec_type, REC_VARIANT_DATA_AND_NONCE | REC_VKD_TABLE));
    assert!(p.walk(&p.dk).is_none());

    let sealed = sealed_media_key(&p.kp, &p.km, UV);
    p.body(REC_MEDIA_KEY_VARIANT_DATA)[16..].copy_from_slice(&sealed);
    let found = p.walk(&p.dk).expect("the second slot");
    assert_eq!((found.uv, found.cvalue_index), (UV, 1));
    assert_eq!((found.kp, found.cvalue), (p.kp, sealed));
}

// The key schedule and the variant number depend on the Processing Key alone.
#[test]
fn what_all_slots_share_is_computed_once() {
    let p = planted(0x40);
    KEY_EXPANSIONS.with(|c| c.set(0));
    AES_G_CALLS.with(|c| c.set(0));
    assert_eq!(p.derive(), Ok(p.km));
    assert_eq!(KEY_EXPANSIONS.with(|c| c.get()), 1);
    assert_eq!(AES_G_CALLS.with(|c| c.get()), 1);
}
