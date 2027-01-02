use super::*;

// Sentinel byte 0xD5 = decimal 213: a derived `Debug` prints `[u8;N]` as
// decimal, so a leak surfaces "213" (no non-secret field is 213). Each type
// must also carry a "redacted" marker so re-adding `#[derive(Debug)]` fails.
const S: u8 = 0xD5;

fn assert_redacted(what: &str, dbg: &str) {
    assert!(
        !dbg.contains("213"),
        "{what}: Debug leaked key bytes (found decimal 213): {dbg}"
    );
    assert!(
        dbg.contains("redacted"),
        "{what}: Debug missing redaction marker: {dbg}"
    );
}

#[test]
fn device_key_debug_is_redacted() {
    let d = DeviceKey {
        key: [S; 16],
        node: 1,
        uv: 2,
        u_mask_shift: 3,
    };
    assert_redacted("DeviceKey", &format!("{d:?}"));
}

#[test]
fn newtype_keys_debug_is_redacted() {
    assert_redacted("Vid", &format!("{:?}", Vid([S; 16])));
    assert_redacted("MediaSerial", &format!("{:?}", MediaSerial([S; 16])));
    assert_redacted("MediaKey", &format!("{:?}", MediaKey([S; 16])));
    assert_redacted("Vuk", &format!("{:?}", Vuk([S; 16])));
    assert_redacted("ProcessingKey", &format!("{:?}", ProcessingKey([S; 16])));
}

#[test]
fn unit_key_debug_is_redacted() {
    assert_redacted("UnitKey", &format!("{:?}", UnitKey::new(0, [S; 16])));
}

// `Debug` must print neither the host private keys nor the certificates. A derived one
// renders the byte arrays (0xBE → 190, 0xEF → 239).
#[test]
fn host_cert_debug_redacts_keys_and_certificates() {
    let c = HostCert {
        private_key: [S; 20],
        certificate: vec![0xBE; 92],
        private_key_v2: Some([S; 32]),
        certificate_v2: Some(vec![0xEF; 132]),
    };
    let s = format!("{c:?}");
    assert_redacted("HostCert", &s);
    assert!(
        !s.contains("190") && !s.contains("239"),
        "certificate bytes must not appear: {s}"
    );
    assert!(s.contains("92") && s.contains("132"), "lengths stay: {s}");
    // Presence of the v2 key stays observable.
    assert!(
        s.contains("Some"),
        "must still show the v2 key WAS present: {s}"
    );
}
