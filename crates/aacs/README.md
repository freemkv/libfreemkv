# aacs

Parses the AACS files of a Blu-ray, UHD or HD DVD disc, derives its unit keys from a key you have,
and decrypts the content, all in memory. It also logs in to the drive, which gives the Volume ID.

No key is included, and the crate does not look for one. It does not read discs or open a drive
either: the caller does, and sends the few commands of the login.

```rust,no_run
use aacs::{content, derive, inf, mkb};

/// Decrypts a clip (`.m2ts`) of a Blu-ray with one unit key.
fn decrypt_clip(
    clip: &mut [u8],
    unit_key_file: &[u8], // AACS/Unit_Key_RO.inf
    mkb: &[u8],           // AACS/MKB_RO.inf
    processing_keys: &[[u8; 16]],
    volume_id: &[u8; 16],
) -> Result<(), Box<dyn std::error::Error>> {
    let inf = inf::parse_unit_key_ro(unit_key_file, mkb::AacsVersion::V10).ok_or("no key file")?;
    let (_, encrypted_key) = inf.encrypted_keys.first().ok_or("no unit key")?;

    derive::check_mkb_class(mkb)?;
    let media_key = derive::derive_media_key_from_pk(mkb, processing_keys).ok_or("no key fits")?;
    let vuk = derive::derive_vuk(&media_key, volume_id);
    let unit_key = derive::decrypt_unit_key(&vuk, encrypted_key);

    let cipher = content::UnitCipher::new(&unit_key);
    for unit in clip.chunks_exact_mut(content::ALIGNED_UNIT_LEN) {
        if content::is_encrypted(unit) {
            cipher.decrypt(unit);
            if !content::is_clean(unit) {
                return Err("wrong key, or a damaged unit".into());
            }
            content::mark_clear(unit); // the flag in its packets: no longer encrypted
        }
    }
    Ok(())
}
```

A Blu-ray, UHD or HD DVD drive gives the Volume ID only to a host that logs in with a certificate.
You bring the certificate, and an implementation of `ScsiTransport` that sends one command to the
drive:

```rust,no_run
use aacs::login::{CertRouteFailure, Login, ScsiTransport};
use aacs::types::HostCert;

fn log_in(
    drive: &mut dyn ScsiTransport,
    certificates: &[HostCert],
) -> Result<[u8; 16], CertRouteFailure> {
    let unlocked = Login::new().unlock(drive, certificates)?;
    if unlocked.bus_key.is_some() {
        println!("the drive encrypts what it sends: see `bus_removal` for how to undo it");
    }
    unlocked.vid.ok_or(CertRouteFailure::VidUnavailable)
}
```

The login is for a Blu-ray or UHD. For an HD DVD write `Login::new().disc(DiscKind::HdDvd)`: a drive
can refuse what is asked for the wrong kind of disc.

`login::drive_certificate` needs no login, and `login::bus_encryption_capable` tells from it whether
the drive can encrypt what it sends.

The constants in `login` and `signature` are no secrets. They are the published parameters of the
two elliptic curves, and the public keys with which the AACS authority's signatures are checked. No
host certificate and no private key is among them.

| Module | What is in it |
|---|---|
| `login` | The login with a host certificate: the Volume ID and the read data key of a UHD drive |
| `keydb` | A key file that you have (`KEYDB.cfg`), with its host certificates |
| `inf` | The key file (`Unit_Key_RO.inf`, HD DVD `VTKF`) and the content certificate |
| `cci` | The copy control flags of a Blu-ray (`CPSUnitNNNNN.cci`) |
| `files` | Which copy of an AACS file is read when the first one is damaged or missing |
| `mkb` | The Media Key Block: records, type, version, revoked hosts and drives |
| `signature` | Whether the AACS authority signed a content certificate or a revocation list |
| `derive` | From a device, processing, media or volume key down to the unit keys |
| `variant` | The Media Key of an AACS 2.1 disc |
| `content` | Blu-ray and UHD: units of 6144 bytes, and the bus encryption of a UHD drive |
| `bus_removal` | Takes the bus encryption off what a UHD drive sends, where there is some |
| `hddvd` | HD DVD: packs of 2048 bytes, and the files of its menus |
| `segment` | The forensic segments of an AACS 2.1 disc |
| `types` | The keys and ids, each a type of its own that hides its bytes in debug output |
| `hex` | Keys and ids from hexadecimal digits |

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
