# freemkv-mp4

Writes and reads MP4 files. The library name is `mp4`.

It stores HEVC and H.264 video, and Dolby Digital (Plus), DTS and DTS-HD, AAC and MPEG audio, one
video track to a file. Frames are stored as they are; nothing is encoded. The index goes to the front,
so that playing can start before the whole file is there. Its space is kept from the length of the
title; where that turns out too small, the index goes to the end and the log says so.

```rust,no_run
use mp4::{Mp4Reader, Mp4Sink};
use packetizer::{FrameSink, FrameSource};
use std::fs::File;
use std::io::{BufReader, BufWriter};

fn main() -> std::io::Result<()> {
    let input = BufReader::new(File::open("in.mp4")?);
    let mut reader = Mp4Reader::from_reader(input, "in".into())?;
    let title = reader.info().clone();
    // What of this title an MP4 file can hold, and why the rest is left out.
    for (stream, why) in mp4::fit_report(&title).skipped {
        println!("stream {stream} is left out: {why:?}");
    }

    let mut sink = Mp4Sink::create(BufWriter::new(File::create("out.mp4")?), &title)?;
    while let Some(frame) = reader.read()? {
        sink.write(&frame)?;
    }
    sink.finish()
}
```

`final_report` tells after `finish` what the file really holds: a track without a frame is left out.
A Dolby Vision track is not signalled as such, and the enhancement layer of a disc is left out.

The reader goes on past damage and counts it in `errors` and `lost_bytes`. Files in fragments
(`moof`) are not read. Give it a buffered reader: samples are small.

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
