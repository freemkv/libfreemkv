# keysources

Finds the unit keys of an AACS disc: in a `keydb.cfg` that you have, or with a key service that you name. The crate
[`aacs`](https://github.com/freemkv/libfreemkv/tree/main/crates/aacs) derives them. No key is included.

```rust,no_run
use aacs::types::Vid;
use freemkv_keysources::{Error, KeySource, KeydbSource, ResolveCtx};

/// What you read from the disc.
struct Disc {
    hash: String,                    // the SHA-1 of AACS/Unit_Key_RO.inf, as 0x and hex digits
    volume_id: [u8; 16],             // from the login to the drive
    mkb: Vec<u8>,                    // AACS/MKB_RO.inf
    encrypted_keys: Vec<[u8; 16]>,   // of Unit_Key_RO.inf
}

impl ResolveCtx for Disc {
    fn disc_hash(&self) -> &str {
        &self.hash
    }
    fn vid(&self) -> Option<Vid> {
        Some(Vid(self.volume_id))
    }
    fn mkb(&self) -> &[u8] {
        &self.mkb
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        &self.encrypted_keys
    }
    fn samples(&self, _n: usize) -> Vec<Vec<u8>> {
        Vec::new() // encrypted units of the content: only a key service asks for them
    }
}

fn print_key_count(disc: &Disc) -> Result<(), Error> {
    let keys = KeydbSource::new("keydb.cfg").get_unit_keys(disc)?;
    println!("{} unit keys", keys.len());
    Ok(())
}
```

- `KeydbSource` reads a local `keydb.cfg`, in every form that libaacs reads. For a disc without an entry it tries the
  processing and device keys of the file. It can also save and update the file from a downloaded `.zip` or `.gz`.
  `KeydbSource::shared(path)` gives every caller in a process one cached index of the file.
- `OnlineSource` asks a remote key service over HTTPS for the keys of a disc, and for the host certificate that some
  drives need. Any service that follows [PROTOCOL.md](PROTOCOL.md) will do. It sends the disc hash, and then only what
  the service asks for: encrypted samples of the content, the key file, the MKB, the Volume ID, and the BD+ files
  `BDSVM/*.svm`. The BD+ files go out in the background after the answer, also when the service has no key. When an
  earlier source has the keys, the service is not asked and gets nothing.
- `KeyFiles` is for a program that works out the keys of a disc itself, as libaacs does. It reads several key files as
  one and gives the keys that can be the disc's one after the other (`Candidates`), and the host certificates. It is no
  `KeySource`: these keys never go to a key service.
- `Certificates` gives the login of `aacs` host certificates from several places, each asked only when the login needs it.
- `keydb_format` is the parser of `keydb.cfg` (`KeyDb`, `DiscEntry`), and `source` has the trait `KeySource`, for a
  source of your own.

| Feature | |
|---|---|
| `online` (default) | `OnlineSource`. Without it the crate has no network code |
| `test-hooks`, `http-on-loopback` | For tests only |

**If you write a key service,** `cargo run -p freemkv-keysources --example mock-service` starts one that follows
PROTOCOL.md, checks every request and says what a client sends. `tests/protocol` has examples to test yours with, and
[openapi.json](openapi.json) describes the requests for tools that read OpenAPI.

Tests use synthetic keys. Never commit real key material or credentials.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
