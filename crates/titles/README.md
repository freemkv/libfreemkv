# titles

Finds the titles of a DVD, HD DVD, Blu-ray or UHD disc and tells which one is the film. A title is
its streams, chapters, clips and sectors, in the same form for every kind of disc. The crate reads
the files that describe them itself: the IFO files of a DVD, the playlists of an HD DVD or Blu-ray,
clip information and menu programs. Damage in a file costs the titles it describes, and never a
panic.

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
    let hint = titles::labels::apply_with(&mut image, &fs, &mut scan.titles, &scan.playlists);
    titles::sort_main_feature(&mut scan.titles, size, hint.as_ref(), first);
    if let Some(film) = scan.titles.first() {
        let tracks = film.audio_streams().count();
        println!("{} {}, {tracks} audio tracks", film.playlist, film.duration_display());
    }
    Ok(())
}
```

The crate reads through [`udf`](https://github.com/freemkv/libfreemkv/tree/main/crates/udf). It
does not decrypt or read drives, and does not find the streams of an HD DVD.

`titles::labels` is a step of its own, and optional. It reads the names that publishers put in their
Blu-ray menus, such as a commentary or a forced subtitle. Everything else follows from a standard
and does not use it. A new menu format is one file in `src/labels`; its `mod.rs` says how.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.

Missing: the discs of DVD recorders, DVD-Audio, and the sector of a time in a title. See the
[roadmap](https://github.com/freemkv/libfreemkv/blob/main/ROADMAP.md).
