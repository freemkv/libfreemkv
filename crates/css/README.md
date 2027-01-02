# css

Recognises, cracks and descrambles CSS, the encryption of DVD-Video. The title keys are found from
the scrambled packs themselves, so no player key is needed, and none is included.

`DiscKeys` finds the keys of a whole disc, in an image or anything else that
[`udf`](https://github.com/freemkv/libfreemkv/tree/main/crates/udf) can read sectors from:

```rust,no_run
use udf::SectorRead;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut image = udf::Image::new(std::fs::File::open("DVD.iso")?)?;
    let fs = udf::read_filesystem(&mut image)?;
    let mut keys = css::DiscKeys::new(&fs, &mut image, None)?;
    let mut sectors = vec![0; 64 * css::SECTOR_LEN];
    for (start, count) in keys.content_ranges() {
        let end = start + count;
        for lba in (start..end).step_by(64) {
            let part = (end - lba).min(64) as usize * css::SECTOR_LEN;
            let n = image.read_sectors(lba, &mut sectors[..part], true)?;
            // Some files show only now that they are scrambled: their key is searched for then.
            keys.decrypt_scanning(lba, &mut sectors[..n], None, &mut |spans| {
                css::crack_rest(&mut image, spans, 64, None)
            })?;
            // `sectors` is plain now: write it out.
        }
    }
    println!("{} packs could not be opened", keys.take_unopened());
    Ok(())
}
```

A DVD drive returns scrambled sectors only after a login. It needs no certificate and gives no key.
You bring an implementation of `ScsiTransport` that sends one command to the drive:

```rust,no_run
use css::login::{Error, ScsiTransport};

fn log_in(drive: &mut dyn ScsiTransport) -> Result<(), Error> {
    if !css::login::unlock(drive)? {
        println!("no DVD, or the drive refused: scrambled sectors may not be readable");
    }
    Ok(())
}
```

`css::login::protection` tells before that whether the disc says it is protected at all.

The tables in `login`, and the five bytes beside them, are no secrets. They are the published
constants of the calculation with which drive and host greet each other, the same for every drive.
No player key and no disc key is among them.

A file you already have needs no disc:

```rust,no_run
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut vob = std::fs::read("VTS_01_1.VOB")?;
    // Not every pack gives the key away: try until one does.
    let mut packs = vob.chunks(css::SECTOR_LEN);
    let key = packs.find_map(css::crack_title_key).ok_or("no key found")?;
    for pack in vob.chunks_mut(css::SECTOR_LEN) {
        css::descramble_sector(&key, pack); // leaves a clear pack alone
    }
    std::fs::write("plain.vob", vob)?;
    Ok(())
}
```

The title files of one set (`VTS_01_1.VOB` to `VTS_01_9.VOB`) share a key. Its menu
(`VTS_01_0.VOB`), `VIDEO_TS.VOB` and the other sets usually have others.
`crack_key_scan` finds the key of one title, in its sectors or from its first one on (`TitleData`), as
players ask for it.
`descramble_region` handles many packs at once and follows a change of the key. The module `verify`
tells whether a key from elsewhere fits some packs.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
