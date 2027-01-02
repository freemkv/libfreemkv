# freemkv-mkv

Writes the title of a disc as a Matroska file, and reads Matroska files back. The library name is
`mkv`.

- `MkvStream` is both the writer and the reader. It writes the chapters, the languages, HDR10 and
  Dolby Vision, and the second view of a Blu-ray 3D. The seek index and the sizes come at the end,
  so the output has to be able to seek.
- `probe_mkv` tells what a file declares, without a read of its clusters.
- `MkvMuxer` writes blocks for tracks that the caller describes, and `ebml` holds the elements.

```rust,no_run
use mkv::MkvStream;
use packetizer::{FrameSink, FrameSource};
use std::fs::File;
use std::io::{self, BufReader, BufWriter};

/// Write the tracks and frames of one Matroska file to another.
fn remux(from: &str, to: &str) -> io::Result<()> {
    let mut input = MkvStream::open(BufReader::new(File::open(from)?))?;
    let mut title = input.info().clone();
    title.codec_privates = (0..title.streams.len())
        .map(|track| input.codec_private(track))
        .collect();

    let file = Box::new(BufWriter::new(File::create(to)?));
    let mut output = MkvStream::create(file, &title, &Default::default())?;
    while let Some(frame) = input.read()? {
        output.write_owned(frame)?;
    }
    output.finish()
}
```
