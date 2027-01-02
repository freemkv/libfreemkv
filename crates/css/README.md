# css

Recognises, cracks and descrambles CSS, the encryption of DVD-Video, in memory. The title key is
found from the scrambled packs themselves, so no player key is needed, and none is included.

The crate does not read discs or log in to a drive: a DVD drive returns scrambled sectors only after
a login, which is up to the caller.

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

All files of one title set share a title key, and another title set usually has another.
`descramble_region` handles many packs at once and follows a change of the key. The module `verify`
tells whether a key from elsewhere fits some packs.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
