# titles

The titles of a DVD, HD DVD or Blu-ray: what a title is made of (streams, chapters, clips, sectors),
and parsers for the files that describe it, which are DVD IFO files, Blu-ray playlists, clip
information and BD-J objects. Damage in a file costs what it hits, and never a panic.

```rust,no_run
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut image = udf::Image::new(std::fs::File::open("movie.iso")?)?;
    let fs = udf::read_filesystem(&mut image)?;
    let file = fs.read_file(&mut image, "/BDMV/PLAYLIST/00800.mpls")?;
    let playlist = titles::mpls::parse(&file)?;
    let minutes = playlist.duration_ticks() as f64 / titles::mpls::MPLS_TICKS_PER_SEC / 60.0;
    println!("{} clips, {minutes:.0} minutes", playlist.play_items.len());
    for stream in &playlist.streams {
        println!("{:#06x} {}", stream.pid, stream.language);
    }
    Ok(())
}
```

The crate reads through [`udf`](https://github.com/freemkv/libfreemkv/tree/main/crates/udf). It
does not decrypt, read drives or choose a main film. Stream names taken from a disc's menus are not
here either.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
