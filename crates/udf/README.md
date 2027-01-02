# udf

Reads the UDF file system of DVD, HD DVD, Blu-ray and UHD discs (UDF 1.02 to 2.60): the directory
tree, whole files, a file to seek in, and where on the disc a file is. It only reads, and it goes on
past damage: a folder or file that cannot be read costs that folder or file, not the disc.

```rust,no_run
use std::io::{Read, Seek, SeekFrom};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut image = udf::Image::new(std::fs::File::open("movie.iso")?)?;
    let fs = udf::read_filesystem(&mut image)?;
    for entry in &fs.root.entries {
        println!("{} {}", entry.name, entry.size);
    }
    // Read from the middle of a file.
    let mut file = fs.open(&mut image, "/BDMV/STREAM/00001.m2ts")?;
    file.seek(SeekFrom::Start(6144 * 1000))?;
    let mut unit = [0u8; 6144];
    file.read_exact(&mut unit)?;
    Ok(())
}
```

`UdfFs::file_map` gives where a file is without holding the reader, for a program that reads many files at
once, and `File::new` reads it through a reader of your own. `open_partition` mounts a partition of your choice without reading its tree, and
`UdfFs::read_folder` then reads one folder. `read_up_to_bad` keeps what comes before a bad sector.

`Image` takes anything that reads and seeks. Two readers do more. `FileSectorSource` reads a large image
file ahead, and on Linux it keeps the file from filling the memory of the system. `DirImage` makes an
image of a folder with the files of a disc, so that a program needs only one way to read.

For another source, such as a drive, implement `SectorRead`: one method reads sectors, one states the size, and `fault` says what a failed read
means, so that one bad sector does not end a walk and a lost drive does. The crate does not read
drives itself, keeps no cache and decrypts nothing: a file of a protected disc comes as it is stored.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
