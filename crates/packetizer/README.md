# packetizer

Cuts video, audio and subtitles into frames and reads what each frame says of itself: its time and
duration, whether it is a keyframe, its picture type, its channels and sample rate. It decodes
nothing, so the frames are the bytes of the source.

It knows H.264, HEVC, VC-1, MPEG-1 and MPEG-2 video, Dolby Digital (Plus), TrueHD, DTS and DTS-HD,
MPEG audio, AAC, FLAC and LPCM, and PGS and DVD subtitles.

```rust,no_run
use packetizer::{Packet, parser_for_codec};
use titles::Codec;

fn main() -> std::io::Result<()> {
    let mut parser = parser_for_codec(Codec::Ac3, None, false);
    let mut frames = Vec::new();
    // A packet may hold any part of the stream: frames are put together across packets.
    for (i, part) in std::fs::read("sound.ac3")?.chunks(4096).enumerate() {
        let packet = Packet {
            pid: 0,
            pts: (i == 0).then_some(0),
            dts: None,
            data: part.to_vec(),
            source: None,
            discontinuity: false,
        };
        parser.parse_into(packet, &mut frames);
    }
    parser.flush_into(&mut frames);
    let ns: u64 = frames.iter().filter_map(|f| f.duration_ns).sum();
    println!("{} frames, {:.1} s", frames.len(), ns as f64 / 1e9);
    Ok(())
}
```

- `codec` has one parser for each codec. A new one is a file there and a line in `parser_for_codec`.
- `Frame`, `FrameSource` and `FrameSink` are what readers and writers of a file format share.
- `timeline` keeps time running across the clips of a Blu-ray, and across damage.
- `resync` drops the pictures that cannot be decoded after a gap.
- `decode_ts` works out the decode times that a format such as MP4 needs.

Splitting a transport or program stream into packets, and writing files, is not done here. The types
of the tracks come from [`titles`](https://github.com/freemkv/libfreemkv/tree/main/crates/titles).

Part of [freemkv](https://github.com/freemkv/freemkv). MIT licence.
