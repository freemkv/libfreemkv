// The codec parsers as the Blu-ray pipeline builds them.

use packetizer::{AccessUnit, CodecParser, Packet, parser_for_codec};
use titles::Codec;

/// The production codec parser for `codec` (BD flavour).
pub struct Parser {
    inner: Box<dyn CodecParser>,
    out: Vec<AccessUnit>,
}

impl Parser {
    /// Parser for `codec`, as the BD pipeline builds it.
    pub fn new(codec: Codec) -> Self {
        Self {
            inner: parser_for_codec(codec, None, false),
            out: Vec::new(),
        }
    }

    /// Parse one PES. Returns `(frames, frame bytes)` emitted by it.
    pub fn parse(&mut self, pts: Option<i64>, data: Vec<u8>) -> (usize, usize) {
        let pes = Packet {
            pid: 0x1100,
            pts,
            dts: None,
            data,
            source: None,
            discontinuity: false,
        };
        self.out.clear();
        self.inner.parse_into(pes, &mut self.out);
        (self.out.len(), self.out.iter().map(|f| f.data.len()).sum())
    }

    /// Drain the parser at end of stream; same counts as [`Self::parse`].
    pub fn flush(&mut self) -> (usize, usize) {
        self.out.clear();
        self.inner.flush_into(&mut self.out);
        (self.out.len(), self.out.iter().map(|f| f.data.len()).sum())
    }
}
