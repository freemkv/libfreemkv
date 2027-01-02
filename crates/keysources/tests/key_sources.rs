//! The published key sources as an application drives them: through the public API and the
//! `KeySource` trait, with a real file on disk. The rules themselves are tested next to the code.

use aacs::types::Vid;
use freemkv_keysources::{KeySource, KeydbSource, OnlineSource, ResolveCtx, UnitKey};

/// A disc known only by its hash, the lookup key a keydb uses.
struct ByHash(&'static str);

impl ResolveCtx for ByHash {
    fn disc_hash(&self) -> &str {
        self.0
    }
    fn vid(&self) -> Option<Vid> {
        None
    }
    fn mkb(&self) -> &[u8] {
        &[]
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        &[]
    }
    fn samples(&self, _n: usize) -> Vec<Vec<u8>> {
        Vec::new()
    }
}

const DISC: ByHash = ByHash("0xaabbccddaabbccddaabbccddaabbccddaabbccdd");
const OTHER_DISC: ByHash = ByHash("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef");

#[test]
fn a_keydb_file_gives_the_unit_key_of_its_disc_and_its_host_certs() {
    let text = format!(
        "; fixture keydb\n\
         | HC | HOST_PRIV_KEY 0x{} | HOST_CERT 0x{}\n\
         | DK | DEVICE_KEY 0x{} | DEVICE_NODE 0x0001 | KEY_UV 0x00000002 | KEY_U_MASK_SHIFT 0x00\n\
         {} = FIXTURE_DISC | U | 1-0x{}\n",
        "00".repeat(20),
        "00".repeat(92),
        "22".repeat(16),
        DISC.0,
        "11".repeat(16),
    );
    let path = std::env::temp_dir().join(format!("fmk-key-sources-{}.cfg", std::process::id()));
    std::fs::write(&path, text).unwrap();
    let source: Box<dyn KeySource> = Box::new(KeydbSource::new(path.as_path()));
    let keys = source.get_unit_keys(&DISC);
    let other = source.get_unit_keys(&OTHER_DISC);
    let certs = source.host_certs(None).unwrap();
    std::fs::remove_file(&path).unwrap();

    // CPS unit 1 of the keydb is position 0.
    assert_eq!(keys.unwrap(), [UnitKey::new(0, [0x11; 16])]);
    assert!(other.unwrap().is_empty());
    assert_eq!(certs.len(), 1);
    assert_eq!(certs[0].certificate.len(), 92);
    // The file is gone: no keys from here, so that another source can still give them.
    assert!(source.get_unit_keys(&DISC).unwrap().is_empty());
    assert_eq!(source.label(), "keydb");
}

#[test]
fn an_online_source_without_a_service_gives_nothing() {
    let source: Box<dyn KeySource> = Box::new(OnlineSource::new("", ""));
    assert!(source.get_unit_keys(&DISC).unwrap().is_empty());
    assert!(source.host_certs(None).unwrap().is_empty());
    assert_eq!(source.label(), "online");
}
