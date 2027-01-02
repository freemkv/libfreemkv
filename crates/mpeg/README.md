# freemkv-mpeg

Reads and writes the two kinds of MPEG stream that discs hold. The library name is `mpeg`.

- Transport streams, as Blu-ray has them: packets of 192 bytes, in `.m2ts` files. `ts::TsDemuxer`
  reads them and `M2tsStream` writes them.
- Program streams, as DVD and HD DVD have them: `.vob`, `.evo` and `.mpg` files. `ps::PsDemuxer`
  reads them and `MpgSink` writes them.

A demultiplexer gives out the packets of each stream with their times. `packetizer` makes frames of
them, and a writer takes frames.

```rust,no_run
use mpeg::M2tsStream;
use mpeg::ts::{TsDemuxer, scan_streams};
use packetizer::{Frame, FrameSink};
use std::fs::File;
use std::io::{self, BufWriter};
use titles::DiscTitle;

/// Print each packet of a transport stream.
fn list(path: &str) -> io::Result<()> {
    let input = std::fs::read(path)?;
    let streams = scan_streams(&input).unwrap_or_default();
    let pids: Vec<u16> = streams.iter().map(|s| s.pid()).collect();
    for packet in TsDemuxer::new(&pids).feed(&input) {
        println!("{:#06x} {:?} {} bytes", packet.pid, packet.pts, packet.data.len());
    }
    Ok(())
}

/// Write the frames of a title as a transport stream.
fn write(path: &str, title: &DiscTitle, frames: Vec<Frame>) -> io::Result<()> {
    let mut sink = M2tsStream::create(BufWriter::new(File::create(path)?), title)?;
    for frame in frames {
        sink.write_owned(frame)?;
    }
    sink.finish()
}
```
