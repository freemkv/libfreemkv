use super::*;
use crate::test_util::{media_key_proof, mkb_record, sealed_media_key, unit_key_ro};

const KEY: [u8; 16] = [
    0x0F, 0x1E, 0x2D, 0x3C, 0x4B, 0x5A, 0x69, 0x78, 0x87, 0x96, 0xA5, 0xB4, 0xC3, 0xD2, 0xE1, 0xF0,
];
const MK: [u8; 16] = [
    0xA0, 0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8, 0xA9, 0xAA, 0xAB, 0xAC, 0xAD, 0xAE, 0xAF,
];

/// An MKB of `(u-mask shift, uv)` slots and their sealed media keys.
fn mkb_of(slots: &[(u8, u32)], cvalues: &[[u8; 16]]) -> Vec<u8> {
    let slots = slots.iter().flat_map(|(shift, uv)| {
        let [a, b, c, d] = uv.to_be_bytes();
        [*shift, a, b, c, d]
    });
    [
        mkb_record(0x10, &[0, 0, 0, 0x20, 0, 0, 0, 0x52]),
        mkb_record(0x86, &media_key_proof(&MK)),
        mkb_record(0x04, &slots.collect::<Vec<_>>()),
        mkb_record(0x05, cvalues.as_flattened()),
    ]
    .concat()
}

/// An MKB whose third and last slot opens with [`KEY`].
struct Planted {
    mkb: Vec<u8>,
    slots: [(u8, u32); 3],
    cvalues: [[u8; 16]; 3],
    /// The Processing Key of the slot.
    pk: [u8; 16],
    /// The uv of the node that [`KEY`] belongs to.
    at: u32,
}

// `path` is the way from the node of the key down to the slot `uv`, in AES-G3 increments: 0 left,
// 2 right. It is written out here and not taken from the walk under test.
fn planted((shift, uv): (u8, u32), at: u32, path: &[u8]) -> Planted {
    let node = path.iter().fold(KEY, |node, &side| aesg3(&node, side));
    let pk = aesg3(&node, 1);
    let slots = [(shift, 0x1100), (shift, 0x2200), (shift, uv)];
    let cvalues = [[0x44; 16], [0x55; 16], sealed_media_key(&pk, &MK, uv)];
    Planted {
        mkb: mkb_of(&slots, &cvalues),
        slots,
        cvalues,
        pk,
        at,
    }
}

fn at_the_slot() -> Planted {
    planted((12, 0x400), 0x400, &[])
}

// Bits 8 to 5 of the slot's uv are 1, 0, 1, 0: right, left, right, left.
fn four_levels_up() -> Planted {
    planted((16, 0x150), 0x100, &[2, 0, 2, 0])
}

// An odd uv is the lowest level of the tree.
fn above_an_odd_slot() -> Planted {
    planted((12, 0x151), 0x152, &[0])
}

// `node` has only the low 16 bits of a device's number.
fn above_16_bits() -> Planted {
    planted((23, 0x0080_0400), 0x0080_0400, &[])
}

#[test]
fn the_position_of_a_key_is_recovered_and_leads_to_the_media_key() {
    for (name, p) in [
        ("at the slot", at_the_slot()),
        ("four levels up", four_levels_up()),
        ("odd", above_an_odd_slot()),
        ("above 16 bits", above_16_bits()),
    ] {
        let dk = recover_dk_position(&p.mkb, &KEY, 1).expect(name);
        assert_eq!((dk.uv, dk.u_mask_shift), (p.at, p.slots[2].0), "{name}");
        assert_eq!(dk.key, KEY, "{name}");
        let keys = derive_media_key_and_pk_from_dk(&p.mkb, &[dk]);
        assert_eq!(keys, Some((MK, p.pk)), "{name}");
        assert_eq!(derive_media_key_from_pk(&p.mkb, &[p.pk]), Some(MK));

        let mut stranger = KEY;
        stranger[15] ^= 1;
        assert!(recover_dk_position(&p.mkb, &stranger, 1).is_none());
        let mut stranger = p.pk;
        stranger[0] ^= 1;
        assert_eq!(derive_media_key_from_pk(&p.mkb, &[stranger]), None);
    }
}

#[test]
fn a_class_ii_type_refuses_an_otherwise_derivable_mkb() {
    let p = at_the_slot();
    let mut class2 = p.mkb;
    class2[4..8].copy_from_slice(&MKB_TYPE_10_CLASS_II.to_be_bytes());
    assert_eq!(mkb_type(&class2), Some(MkbType::ClassII));
    assert_eq!(derive_media_key_from_pk(&class2, &[p.pk]), None);
}

// A shift of 200 comes from a disc or a key file: unguarded, it would panic.
#[test]
fn no_node_is_given_for_a_key_the_mkb_does_not_open() {
    let mkb = at_the_slot().mkb;
    for shift in [12, 200] {
        assert!(resolve_dk_node(&mkb, &[0x11; 16], 0x400, shift).is_none());
        assert!(resolve_dk_node(&[], &KEY, 0x400, shift).is_none());
    }
}

#[test]
fn the_probe_functions_repeat_the_check_of_a_media_key() {
    let (mkb, proof) = (at_the_slot().mkb, media_key_proof(&MK));
    assert_eq!(probe::mkb_mk_dv(&mkb), Some(proof));
    assert_eq!(probe::aes_dec(&MK, &proof)[..8], VERIFY_MAGIC);
    assert!(probe::km_verifies(&mkb, &MK));
    let mut wrong = MK;
    wrong[15] ^= 1;
    assert!(!probe::km_verifies(&mkb, &wrong));
    let without = mkb_record(0x10, &[0; 8]);
    assert_eq!(probe::mkb_mk_dv(&without), None);
    assert!(!probe::km_verifies(&without, &MK), "not verifiable");
}

// `[C]` §3.2.3: all ones above the lowest set bit.
#[test]
fn calc_v_mask_is_all_ones_above_the_lowest_set_bit() {
    for (uv, mask) in [
        (0x0001, 0xFFFF_FFFE),
        (0x0002, 0xFFFF_FFFC),
        (0x0400, 0xFFFF_F800),
        (0x9400, 0xFFFF_F800),
        (0x9800, 0xFFFF_F000),
        (0x00FF, 0xFFFF_FFFE),
    ] {
        assert_eq!(calc_v_mask(uv), mask, "{uv:#x}");
    }
}

#[test]
fn calc_pk_from_dk_walks_the_uv_bits_right_left_right_left() {
    let (slot, ancestor) = (0xFFFF_FFE0, 0xFFFF_FE00);
    let pk = four_levels_up().pk;
    assert_eq!(calc_pk_from_dk(&KEY, 0x150, slot, ancestor), pk);
    assert_eq!(calc_pk_from_dk(&KEY, 0x150, slot, slot), aesg3(&KEY, 1));
}

// A damaged MKB: the slot that opens has no sealed key.
#[test]
fn a_slot_without_a_sealed_key_is_skipped() {
    let p = four_levels_up();
    let dk = recover_dk_position(&p.mkb, &KEY, 1).expect("position");
    let mkb = mkb_of(&p.slots, &p.cvalues[..2]);
    assert_eq!(derive_media_key_from_dk(&mkb, &[dk]), None);
    assert!(recover_dk_position(&mkb, &KEY, 1).is_none());
    assert_eq!(derive_media_key_from_pk(&mkb, &[p.pk]), None);
    assert_eq!(derive_media_key_from_pk(&mkb_of(&[], &[]), &[p.pk]), None);
}

// `[C]` §3.2.5.1.5: the table ends at the first entry with a revoked marker.
#[test]
fn a_revoked_marker_slot_terminates_the_subset_difference_table() {
    let p = four_levels_up();
    let dk = recover_dk_position(&p.mkb, &KEY, 1).expect("position");
    let mut slots = p.slots;
    slots[1].0 = 0xC0;
    let mkb = mkb_of(&slots, &p.cvalues);
    assert_eq!(derive_media_key_from_dk(&mkb, &[dk]), None);
    assert!(recover_dk_position(&mkb, &KEY, 1).is_none());
    assert_eq!(derive_media_key_from_pk(&mkb, &[p.pk]), None);
}

#[test]
fn one_key_schedule_per_processing_key_serves_all_slots() {
    let p = four_levels_up();
    KEY_EXPANSIONS.with(|c| c.set(0));
    let found = derive_media_key_from_pk(&p.mkb, &[[0xFF; 16], p.pk]);
    assert_eq!(found, Some(MK));
    assert_eq!(KEY_EXPANSIONS.with(|c| c.get()), 2);
}

// The media key shares bits with `uv`, so that an OR in place of the XOR shows.
#[test]
fn validate_processing_key_xors_the_uv_into_the_media_key_tail() {
    const UV: u32 = 0xF0F0_F0F0;
    let (pk, mk) = ([0x5A; 16], [0xFF; 16]);
    let sealed = sealed_media_key(&pk, &mk, UV);
    let found = validate_processing_key(&new_cipher_for(&pk), &sealed, UV, &media_key_proof(&mk));
    assert_eq!(found, Some(mk));
}

#[test]
fn resolve_candidate_walks_a_device_key_down_to_the_unit_keys() {
    let p = at_the_slot();
    let dk = recover_dk_position(&p.mkb, &KEY, 1).expect("position");
    let inf = unit_key_ro(AacsVersion::V10, &[[0xAB; 16]], &[]);
    let (candidate, vid) = (KeyCandidate::Dk(dk), [0x5A; 16]);
    let chain = resolve_candidate(&candidate, &p.mkb, &inf, Some(Vid(vid)), AacsVersion::V10)
        .expect("derives");
    let vuk = derive_vuk(&MK, &vid);
    assert!(chain.mk == Some(MediaKey(MK)));
    assert!(chain.pk == Some(ProcessingKey(p.pk)));
    assert!(chain.vuk == Some(Vuk(vuk)));
    assert_eq!(chain.unit_keys, [(1, decrypt_unit_key(&vuk, &[0xAB; 16]))]);
}

// The counter of key schedules sees only the work of its own thread.
#[test]
fn a_small_mkb_is_searched_on_the_calling_thread() {
    let slots: Vec<_> = (0..8).map(|i| (16, 0x1100 + (i << 8))).collect();
    let mkb = mkb_of(&slots, &[[0; 16]; 8]);
    KEY_EXPANSIONS.with(|c| c.set(0));
    assert!(recover_dk_position(&mkb, &[0xFF; 16], 8).is_none());
    assert!(KEY_EXPANSIONS.with(|c| c.get()) >= 8);
}

#[test]
fn a_key_recovered_by_descent_opens_its_own_slot_on_another_disc() {
    let first = planted((16, 0x200), 0x400, &[0]);
    let dk = recover_dk_position(&first.mkb, &KEY, 1).expect("opens by descent");
    assert_eq!(dk.uv, 0x400);
    let other = planted((16, 0x400), 0x400, &[]);
    assert_eq!(derive_media_key_from_dk(&other.mkb, &[dk]), Some(MK));
}

// Long enough to be shared out between threads.
#[test]
fn recover_dk_position_finds_the_slot_in_every_share_of_a_long_table() {
    let p = at_the_slot();
    for threads in [1, 4] {
        for (len, at) in [(1000, 3), (1000, 999), (129, 128)] {
            let mut slots = vec![(12, 0x1100); len];
            let mut cvalues = vec![[0x11; 16]; len];
            (slots[at], cvalues[at]) = (p.slots[2], p.cvalues[2]);
            let mkb = mkb_of(&slots, &cvalues);
            let found = recover_dk_position(&mkb, &KEY, threads).expect("the planted slot");
            assert_eq!((found.uv, found.u_mask_shift), (0x400, 12));
            assert!(recover_dk_position(&mkb, &[0x42; 16], threads).is_none());
        }
    }
}
