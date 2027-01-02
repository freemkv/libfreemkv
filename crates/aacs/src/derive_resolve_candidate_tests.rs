use super::*;
use crate::test_util::{mkb, mkb_record, sealed_key, unit_key_ro, vtkf};

const V10: AacsVersion = AacsVersion::V10;
const VID: Vid = Vid([0x42; 16]);

fn type_record(mkb_type: u32) -> Vec<u8> {
    mkb_record(0x10, &[mkb_type.to_be_bytes(), [0, 0, 0, 1]].concat())
}

// Reported as such, and not as a key that is missing.
#[test]
fn a_class_ii_mkb_is_an_explicit_unsupported_class() {
    let class2 = type_record(MKB_TYPE_10_CLASS_II);
    let err = check_mkb_class(&class2).expect_err("class II is unsupported");
    assert_eq!(err, MkbClassError::Unsupported(MkbType::ClassII));
    assert!(err.to_string().contains("ClassII"), "{err}");
    for mkb in [
        type_record(MKB_TYPE_4_PRERECORDED),
        type_record(MKB_20_CATEGORY_C),
        Vec::new(),
    ] {
        assert_eq!(check_mkb_class(&mkb), Ok(()));
    }
}

#[test]
fn resolved_chain_debug_is_redacted() {
    let chain = ResolvedChain {
        unit_keys: vec![(1, [0xD5; 16])],
        vuk: None,
        mk: None,
        pk: None,
        dk: None,
    };
    let text = format!("{chain:?}");
    assert!(!text.contains("213"), "{text}");
    assert!(text.contains("unit_keys_len"), "{text}");
}

#[test]
fn a_volume_key_gives_every_unit_key_with_its_number() {
    let vuk = Vuk([0x33; 16]);
    let keys = [[0x11; 16], [0x22; 16], [0x44; 16]];
    let inf = unit_key_ro(V10, &keys.map(|k| sealed_key(&vuk.0, &k)), &[]);
    let chain = resolve_candidate(&KeyCandidate::Vuk(vuk), &[], &inf, None, V10).expect("derives");
    assert_eq!(chain.unit_keys, [(1, keys[0]), (2, keys[1]), (3, keys[2])]);
    assert_eq!(chain.vuk, Some(vuk));
    assert!(chain.mk.is_none() && chain.pk.is_none() && chain.dk.is_none());
}

// A unit key knows its place in the file; what is given is the number the file has for it.
#[test]
fn a_unit_key_gets_the_number_its_file_declares() {
    let number = |file: &[u8], idx| {
        let uk = KeyCandidate::Uk(UnitKey::new(idx, [9; 16]));
        let chain = resolve_candidate(&uk, &[], file, None, V10).expect("terminal");
        assert!(chain.vuk.is_none() && chain.mk.is_none());
        assert_eq!(chain.unit_keys[0].1, [9; 16]);
        chain.unit_keys[0].0
    };
    let inf = unit_key_ro(V10, &[[0x11; 16], [0x22; 16]], &[]);
    assert_eq!(number(&inf, 1), 2);
    let gaps = vtkf("VPLST000.XPL", &[1; 16], &[(2, [0; 16]), (5, [0; 16])]);
    assert_eq!((number(&gaps, 0), number(&gaps, 1)), (2, 5));
    assert_eq!(number(&gaps, 7), 7, "no such entry: the place");
    assert_eq!(number(&[0; 4], 3), 3, "no such file: the place");
}

#[test]
fn a_processing_key_drives_the_full_chain_with_a_volume_id_only() {
    let (pk, mk, unit_key) = ([0x1B; 16], [0xA5; 16], [0x7E; 16]);
    let mkb = mkb(68, &pk, &mk);
    let inf = unit_key_ro(V10, &[sealed_key(&derive_vuk(&mk, &VID.0), &unit_key)], &[]);
    for candidate in [
        KeyCandidate::Pk(ProcessingKey(pk)),
        KeyCandidate::Mk(MediaKey(mk)),
    ] {
        let chain = resolve_candidate(&candidate, &mkb, &inf, Some(VID), V10).expect("resolves");
        assert_eq!(chain.mk, Some(MediaKey(mk)));
        assert_eq!(chain.unit_keys, [(1, unit_key)]);
        assert!(resolve_candidate(&candidate, &mkb, &inf, None, V10).is_none());
    }
}

// `Kvu = AES-128D(Km, IDv) XOR IDv` ([PR]/[BD] §3.3), with the vector of FIPS-197, appendix C.1.
#[test]
fn derive_vuk_matches_the_fips197_aes_decrypt_xor_relation() {
    let key: [u8; 16] = std::array::from_fn(|i| i as u8);
    let plain: [u8; 16] = std::array::from_fn(|i| i as u8 * 0x11);
    let cipher = [
        0x69, 0xC4, 0xE0, 0xD8, 0x6A, 0x7B, 0x04, 0x30, 0xD8, 0xCD, 0xB7, 0x80, 0x70, 0xB4, 0xC5,
        0x5A,
    ];
    let want: [u8; 16] = std::array::from_fn(|i| plain[i] ^ cipher[i]);
    assert_eq!(derive_vuk(&key, &cipher), want);
}

// The distance of the keys follows the version handed in, whatever the MKB says.
#[test]
fn unit_keys_are_read_at_the_distance_of_the_version() {
    let vuk = [0x44; 16];
    // The second key of AACS 2 is at +64; where AACS 1 has it, at +48, stands another.
    let mut inf = unit_key_ro(AacsVersion::V20, &[[0xA0; 16], [0x20; 16]], &[]);
    let second = inf.len() - 64;
    inf[second - 16..second].fill(0x10);
    let uhd_mkb = type_record(MKB_20_CATEGORY_C);
    for (version, sealed) in [
        (AacsVersion::V10, 0x10),
        (AacsVersion::V20, 0x20),
        (AacsVersion::V21, 0x20),
    ] {
        for mkb in [&uhd_mkb[..], &[]] {
            let candidate = KeyCandidate::Vuk(Vuk(vuk));
            let chain = resolve_candidate(&candidate, mkb, &inf, None, version).expect("derives");
            let keys = [0xA0, sealed].map(|b| decrypt_unit_key(&vuk, &[b; 16]));
            assert_eq!(chain.unit_keys, [(1, keys[0]), (2, keys[1])], "{version:?}");
        }
    }
}

// Derivation does not check the media key: that is for the caller, with a unit of the disc.
#[test]
fn a_wrong_media_key_is_not_refused() {
    let mkb = mkb(68, &[1; 16], &[0xC3; 16]);
    let wrong = MediaKey([0x77; 16]);
    assert!(!probe::km_verifies(&mkb, &wrong.0));
    let inf = unit_key_ro(V10, &[[0x9A; 16]], &[]);
    let chain =
        resolve_candidate(&KeyCandidate::Mk(wrong), &mkb, &inf, Some(VID), V10).expect("derives");
    let vuk = derive_vuk(&wrong.0, &VID.0);
    assert_eq!((chain.mk, chain.vuk), (Some(wrong), Some(Vuk(vuk))));
    assert_eq!(chain.unit_keys, [(1, decrypt_unit_key(&vuk, &[0x9A; 16]))]);
}
