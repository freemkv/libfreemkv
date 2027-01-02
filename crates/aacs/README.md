# aacs

Parses the AACS files of a Blu-ray, UHD or HD DVD disc, derives its unit keys from a key you have,
and decrypts the content, all in memory.

No key is included, and the crate does not look for one. It does not read discs or log in to a
drive either: the Volume ID and, for UHD, the read data key come from a login, which is up to the
caller.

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

| Module | What is in it |
|---|---|
| `keydb` | A key file that you have (`KEYDB.cfg`) |
| `inf` | The key file (`Unit_Key_RO.inf`, HD DVD `VTKF`) and the content certificate |
| `cci` | The copy control flags of a Blu-ray (`CPSUnitNNNNN.cci`) |
| `mkb` | The Media Key Block: records, type, version, revoked hosts and drives |
| `derive` | From a device, processing, media or volume key down to the unit keys |
| `variant` | The Media Key of an AACS 2.1 disc |
| `content` | Blu-ray and UHD: units of 6144 bytes, and the bus encryption of a UHD drive |
| `hddvd` | HD DVD: packs of 2048 bytes, and the files of its menus |
| `segment` | The forensic segments of an AACS 2.1 disc |

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
