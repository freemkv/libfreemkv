# menus

Tells what a DVD, Blu-ray or UHD disc plays when it is put in a player. It reads the disc's own
navigation commands and follows them from the start, as a player would, until they play something.

```rust,no_run
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut image = udf::Image::new(std::fs::File::open("movie.iso")?)?;
    let fs = udf::read_filesystem(&mut image)?;
    if fs.find_dir("/VIDEO_TS").is_some() {
        let vmg = fs.read_file(&mut image, "/VIDEO_TS/VIDEO_TS.IFO")?;
        if let Some(first) = menus::dvd::first_play(&vmg) {
            println!("title {} (title set {})", first.title, first.vtsn);
        }
    } else if let Some(id) = menus::bluray::first_play(&mut image, &fs, |_| true) {
        println!("playlist {id:05}.mpls");
    }
    Ok(())
}
```

On a Blu-ray the caller says which playlists count as a film, so that a logo or a warning at the
start is passed over. The crate gives no answer for a disc that waits at a menu, starts a Java
program or has damaged navigation. It draws no menus and runs no Java: the module
`bluray::bdjo` only reads which program a disc would start.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.

Missing: playing a menu, with its buttons and pictures, and Java menus. See the
[roadmap](https://github.com/freemkv/libfreemkv/blob/main/ROADMAP.md).
