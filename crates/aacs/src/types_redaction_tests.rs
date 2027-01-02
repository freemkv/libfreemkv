use super::*;
use crate::inf::UnitKeyFile;
use crate::mkb::AacsVersion;

// 0xD5 is 213 in decimal, as a derived `Debug` would print it.
const S: u8 = 0xD5;

#[test]
fn no_debug_output_shows_a_key() {
    let device_key = DeviceKey {
        key: [S; 16],
        node: 1,
        uv: 2,
        u_mask_shift: 3,
    };
    let key_file = UnitKeyFile {
        disc_hash: [S; 20],
        app_type: 1,
        num_bdmv_dir: 1,
        use_skb_mkb: false,
        version: AacsVersion::V20,
        encrypted_keys: vec![(0, [S; 16]), (1, [S; 16])],
        title_cps_unit: vec![0, 1],
    };
    let host_cert = HostCert {
        private_key: [S; 20],
        certificate: vec![S; 92],
        private_key_v2: Some([S; 32]),
        certificate_v2: Some(vec![S; 132]),
    };
    let key_file = format!("{key_file:?}");
    let host_cert = format!("{host_cert:?}");
    assert!(key_file.contains("encrypted_keys_len: 2"), "{key_file}");
    for shown in ["92", "132", "Some"] {
        assert!(host_cert.contains(shown), "{host_cert}");
    }
    for text in [
        key_file,
        host_cert,
        format!("{device_key:?}"),
        format!("{:?}", Vid([S; 16])),
        format!("{:?}", MediaSerial([S; 16])),
        format!("{:?}", MediaKey([S; 16])),
        format!("{:?}", Vuk([S; 16])),
        format!("{:?}", ProcessingKey([S; 16])),
        format!("{:?}", UnitKey::new(0, [S; 16])),
    ] {
        assert!(!text.contains("213"), "{text}");
        assert!(text.contains("redacted"), "{text}");
    }
}
