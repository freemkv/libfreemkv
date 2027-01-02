# titles

Finds the titles of a DVD, HD DVD, Blu-ray or UHD disc and tells which one is the film. A title is
its streams, chapters, clips and sectors. The parsers are here too: DVD IFO files, Blu-ray
playlists, clip information and BD-J objects. Damage in a file costs the titles it describes, and
never a panic.

```rust,no_run
use udf::SectorRead;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut image = udf::Image::new(std::fs::File::open("movie.iso")?)?;
    let size = u64::from(image.capacity_sectors()) * udf::SECTOR_BYTES as u64;
    let fs = udf::read_filesystem(&mut image)?;
    let mut scan = titles::scan(&mut image, &fs)?;
    titles::sort_canonical(&mut scan.titles, size);
    let first = match scan.first_play {
        None => titles::first_play_bluray(&mut image, &fs, &scan.titles),
        dvd => dvd,
    };
    titles::sort_main_feature(&mut scan.titles, size, None, first);
    if let Some(film) = scan.titles.first() {
        let tracks = film.audio_streams().count();
        println!("{} {}, {tracks} audio tracks", film.playlist, film.duration_display());
    }
    Ok(())
}
```

The crate reads through [`udf`](https://github.com/freemkv/libfreemkv/tree/main/crates/udf). It
does not decrypt or read drives. The streams of an HD DVD and the stream names in a disc's menus
are not here either.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.

Missing: the discs of DVD recorders, DVD-Audio, and the sector of a time in a title. See the
[roadmap](https://github.com/freemkv/libfreemkv/blob/main/ROADMAP.md).
