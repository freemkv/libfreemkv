//! Classification of [`ScsiSense`] predicate methods against SPC-4
//! §4.5.6 Table 28 sense keys.
use super::*;

fn s(key: u8) -> ScsiSense {
    ScsiSense {
        sense_key: key,
        asc: 0,
        ascq: 0,
    }
}

#[test]
fn each_specific_predicate_is_exclusive() {
    // Each is_* predicate matches exactly its one key and no other.
    // Catches a copy-paste bug where e.g. is_not_ready compared the
    // wrong constant.
    type SenseCase = (u8, fn(&ScsiSense) -> bool);
    let cases: &[SenseCase] = &[
        (SENSE_KEY_HARDWARE_ERROR, ScsiSense::is_hardware_error),
        (SENSE_KEY_NOT_READY, ScsiSense::is_not_ready),
        (SENSE_KEY_UNIT_ATTENTION, ScsiSense::is_unit_attention),
        (SENSE_KEY_ILLEGAL_REQUEST, ScsiSense::is_illegal_request),
    ];
    for &(key, pred) in cases {
        for other in 0u8..=0x0F {
            let got = pred(&s(other));
            assert_eq!(
                got,
                other == key,
                "predicate for key {key:#x} fired on {other:#x}"
            );
        }
    }
}

#[test]
fn none_constant_and_default_agree_and_are_no_sense() {
    // SPC-4 §4.5.3: empty sense reply is NO SENSE (key 0). Both the
    // NONE constant and Default must be the all-zero triple.
    assert_eq!(ScsiSense::NONE, ScsiSense::default());
    assert_eq!(ScsiSense::NONE.sense_key, SENSE_KEY_NO_SENSE);
}

// is_css_locked must require the exact 05/6F/03 triple (all three
// fields ANDed, not ORed) — the CSS crack scan relies on it to
// distinguish "encrypted but locked" from "unreadable".
#[test]
fn is_css_locked_requires_exact_key_asc_ascq_triple() {
    // The real signature: true.
    assert!(
        ScsiSense {
            sense_key: SENSE_KEY_ILLEGAL_REQUEST,
            asc: 0x6F,
            ascq: 0x03,
        }
        .is_css_locked()
    );
    // Right key, wrong ASC only -> must be false (rules out `||`
    // between key and asc, and rules out the `true` constant mutant).
    assert!(
        !ScsiSense {
            sense_key: SENSE_KEY_ILLEGAL_REQUEST,
            asc: 0x00,
            ascq: 0x03,
        }
        .is_css_locked()
    );
    // Right key, right ASC, wrong ASCQ -> must be false (rules out `||`
    // between asc and ascq).
    assert!(
        !ScsiSense {
            sense_key: SENSE_KEY_ILLEGAL_REQUEST,
            asc: 0x6F,
            ascq: 0x00,
        }
        .is_css_locked()
    );
    // Right ASC/ASCQ but wrong key (e.g. a bare ILLEGAL REQUEST with
    // unrelated ASC/ASCQ would already fail above; here flip the key
    // instead) -> must be false.
    assert!(
        !ScsiSense {
            sense_key: SENSE_KEY_MEDIUM_ERROR,
            asc: 0x6F,
            ascq: 0x03,
        }
        .is_css_locked()
    );
}
