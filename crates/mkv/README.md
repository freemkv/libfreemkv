# freemkv-mkv

Writes the title of a disc as a Matroska file, and reads Matroska files back. The library name is
`mkv`.

- `MkvStream` is both the writer and the reader. It writes the chapters, the languages, HDR10 and
  Dolby Vision, and the second view of a Blu-ray 3D. The seek index and the sizes come at the end,
  so the output has to be able to seek.
- `probe_mkv` tells what a file states of itself and its tracks, without a read of its frames.
- `MkvMuxer` is the writer underneath, for tracks that you describe yourself, and `ebml` has the
  elements of the format.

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
    for track in 0..title.streams.len() {
        output.set_track_timing(track, input.track_timing(track))?;
    }
    while let Some(frame) = input.read()? {
        output.write_owned(frame)?;
    }
    output.finish()
}
```

Reading goes on past damage. `errors` and `lost_bytes` of the reader count what is missing. The reader
only goes forward, so chapters behind the frames are not read. Without a keyframe `finish` returns
`Error::Empty` and the file holds no frame. After a failed write the file is not whole: no later frame
is written, and `finish` fails.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
