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
fn host_cert_debug_is_redacted() {
    let h = HostCert {
        private_key: [S; 20],
        certificate: vec![0u8; 92],
        private_key_v2: Some([S; 32]),
        certificate_v2: None,
    };
    assert_redacted("HostCert", &format!("{h:?}"));
}
