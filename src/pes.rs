//! Frames between an input and an output, and their form on the wire (`network://`, `stdio://`).
//!
//! A [`PesSource`] yields frames with `read()`; a [`PesSink`] takes them with `write()`.
//! Each handles its own format internally.
//!
//! source.read()     → frame (sectors → decrypt → demux internally)
//! sink.write(frame) → output file or wire (mux internally)

use crate::bytes::{le32, le64};

use crate::packetizer::{Frame, FrameSink};
pub use crate::packetizer::{
    Frame as PesFrame, FrameSink as PesSink, FrameSource as PesSource, SourcePos, TrackTiming,
};

// Shared by `serialize`/`deserialize` so the wire format round-trips.
// Oversized frames are rejected on write rather than hard-erroring
// mid-stream on read.
const MAX_FRAME_SIZE: usize = 256 * 1024 * 1024; // 256 MiB

/// Sentinel value for `duration_ns` on the wire: `u64::MAX` means `None`.
/// Valid durations are always much smaller (u64::MAX ns ≈ 584 years).
const DURATION_NONE_SENTINEL: u64 = u64::MAX;

/// Serialize to bytes:
/// track(1) | pts(8 LE) | keyframe(1) | duration_ns(8 LE) | len(4 LE) | data
///
/// `duration_ns` is encoded as `u64::MAX` when `None`, or the value when `Some`.
pub fn serialize(frame: &Frame, w: &mut dyn std::io::Write) -> std::io::Result<()> {
    serialize_ext(frame, w, false)
}

/// [`serialize`] plus, when `padded` (FMKV header v2), an
/// 8-byte LE `discard_padding_ns` after the fixed header.
pub(crate) fn serialize_ext(
    frame: &Frame,
    w: &mut dyn std::io::Write,
    padded: bool,
) -> std::io::Result<()> {
    if frame.track > 255 {
        return Err(crate::error::Error::PesTrackTooLarge { track: frame.track }.into());
    }
    // Enforce the same ceiling the reader uses, so a frame that writes
    // can always be read back (round-trippable wire format).
    if frame.data.len() > MAX_FRAME_SIZE {
        return Err(crate::error::Error::PesFrameTooLarge {
            size: frame.data.len(),
        }
        .into());
    }
    let duration_wire = frame.duration_ns.unwrap_or(DURATION_NONE_SENTINEL);
    w.write_all(&[frame.track as u8])?;
    w.write_all(&frame.pts.to_le_bytes())?;
    w.write_all(&[if frame.keyframe { 1 } else { 0 }])?;
    w.write_all(&duration_wire.to_le_bytes())?;
    w.write_all(&(frame.data.len() as u32).to_le_bytes())?;
    if padded {
        w.write_all(&frame.discard_padding_ns.to_le_bytes())?;
    }
    w.write_all(&frame.data)
}

/// Deserialize from bytes. Returns None at a clean end of stream.
///
/// A clean EOF is exactly zero bytes available before the next frame.
/// A partial header (1-21 bytes, e.g. a crash or short write) is a real
/// error (`UnexpectedEof`), not silently treated as EOF — otherwise
/// truncated `.pes` data would be accepted as a graceful end.
pub fn deserialize(r: &mut dyn std::io::Read) -> std::io::Result<Option<Frame>> {
    deserialize_ext(r, false)
}

/// [`deserialize`] for a stream whose FMKV header says
/// frames carry the `discard_padding_ns` extension (`padded`).
pub(crate) fn deserialize_ext(
    r: &mut dyn std::io::Read,
    padded: bool,
) -> std::io::Result<Option<Frame>> {
    // Probe one byte first to distinguish clean EOF from a truncated header.
    // Loop on EINTR so a recoverable interrupted read doesn't fail — symmetric
    // with read_exact's internal retry for the rest of the header and data.
    let mut first = [0u8; 1];
    loop {
        match r.read(&mut first) {
            Ok(0) => return Ok(None), // clean EOF, no frame started
            Ok(_) => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }

    let mut header = [0u8; 22]; // 1 + 8 + 1 + 8 + 4
    header[0] = first[0];
    // The remaining 21 header bytes must be present; a short read here is
    // a truncated frame, propagated as UnexpectedEof.
    r.read_exact(&mut header[1..])?;
    let track = header[0] as usize;
    let pts = le64(&header, 1) as i64;
    let keyframe = header[9] != 0;
    let duration_wire = le64(&header, 10);
    let duration_ns = (duration_wire != DURATION_NONE_SENTINEL).then_some(duration_wire);
    let len = le32(&header, 18) as usize;
    let mut discard_padding_ns = 0;
    if padded {
        let mut ext = [0u8; 8];
        r.read_exact(&mut ext)?;
        discard_padding_ns = i64::from_le_bytes(ext);
    }
    if len > MAX_FRAME_SIZE {
        return Err(crate::error::Error::PesFrameTooLarge { size: len }.into());
    }
    // Grow INCREMENTALLY (not `vec![0u8; len]`): `len` is attacker-controlled to 256 MiB, so
    // a truncated stream claiming a huge frame must not pre-allocate the max. Read each chunk
    // straight into `data`'s own tail — no scratch buffer, no second copy; short reads EOF.
    const GROW_CHUNK: usize = 1024 * 1024; // 1 MiB growth step
    let mut data: Vec<u8> = Vec::with_capacity(len.min(GROW_CHUNK));
    let mut filled = 0usize;
    while filled < len {
        let want = (len - filled).min(GROW_CHUNK);
        data.resize(filled + want, 0);
        r.read_exact(&mut data[filled..filled + want])?;
        filled += want;
    }
    Ok(Some(Frame {
        discard_padding_ns,
        track,
        pts,
        keyframe,
        data,
        duration_ns,
        // Provenance and coding are not carried on the wire — a frame read
        // back from a network:// / stdio:// / .pes hop has no source bytes
        // or parser context to attribute.
        source: None,
        coding: None,
    }))
}

/// Wraps any output sink and counts bytes written.
///
/// The mux driver wraps every sink in it: `MuxOutcome::bytes_written` and
/// `Event::BytesWritten` come from this count.
pub struct CountingStream {
    inner: Box<dyn FrameSink>,
    written: u64,
}

impl CountingStream {
    pub fn new(inner: Box<dyn FrameSink>) -> Self {
        Self { inner, written: 0 }
    }

    /// Total bytes of PES frame data written through this stream.
    pub fn bytes_written(&self) -> u64 {
        self.written
    }
}

impl FrameSink for CountingStream {
    fn write(&mut self, frame: &Frame) -> std::io::Result<()> {
        // Only count bytes that actually made it to the inner sink, so a
        // failed write doesn't permanently inflate bytes_written().
        self.inner.write(frame)?;
        self.written += frame.data.len() as u64;
        Ok(())
    }

    fn write_owned(&mut self, frame: Frame) -> std::io::Result<()> {
        let len = frame.data.len() as u64;
        self.inner.write_owned(frame)?;
        self.written += len;
        Ok(())
    }

    fn finish(&mut self) -> std::io::Result<()> {
        self.inner.finish()
    }

    fn finish_incomplete(&mut self) -> std::io::Result<()> {
        self.inner.finish_incomplete()
    }

    fn set_track_timing(&mut self, track: usize, timing: TrackTiming) -> std::io::Result<()> {
        self.inner.set_track_timing(track, timing)
    }

    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> std::io::Result<bool> {
        self.inner.set_codec_private(track, data)
    }

    fn undelivered_streams(&self) -> Vec<usize> {
        self.inner.undelivered_streams()
    }
}

#[cfg(test)]
#[path = "pes_tests.rs"]
mod tests;
