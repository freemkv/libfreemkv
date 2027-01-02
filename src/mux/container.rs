//! The readers and writers of the format crates, with their errors as `Error`: a caller tells
//! an error by its number, and the crates have none.

use super::meta;
use crate::disc::DiscTitle;
use crate::error_from::of_format;
use packetizer::{Frame, FrameSink, FrameSource, TrackTiming};
use std::io::{self, Seek, Write};
use std::ops::{Deref, DerefMut};

/// A reader or writer of a format crate, whose errors are [`Error`](crate::error::Error)s.
pub struct Container<S>(S);

impl<S> Container<S> {
    /// What a format crate opened.
    pub(crate) fn of(opened: io::Result<S>) -> io::Result<Self> {
        opened.map(Container).map_err(of_format)
    }
}

impl<S> Deref for Container<S> {
    type Target = S;
    fn deref(&self) -> &S {
        &self.0
    }
}

impl<S> DerefMut for Container<S> {
    fn deref_mut(&mut self) -> &mut S {
        &mut self.0
    }
}

impl<S: FrameSource> FrameSource for Container<S> {
    fn read(&mut self) -> io::Result<Option<Frame>> {
        self.0.read().map_err(of_format)
    }

    fn has_buffered(&self) -> bool {
        self.0.has_buffered()
    }

    fn info(&self) -> &DiscTitle {
        self.0.info()
    }

    fn track_timing(&self, track: usize) -> TrackTiming {
        self.0.track_timing(track)
    }

    fn codec_private(&self, track: usize) -> Option<Vec<u8>> {
        self.0.codec_private(track)
    }

    fn headers_ready(&self) -> bool {
        self.0.headers_ready()
    }

    fn config_changes(&self) -> Vec<(usize, u64)> {
        self.0.config_changes()
    }

    fn errors(&self) -> u64 {
        self.0.errors()
    }

    fn lost_bytes(&self) -> u64 {
        self.0.lost_bytes()
    }
}

impl<S: FrameSink> FrameSink for Container<S> {
    fn write(&mut self, frame: &Frame) -> io::Result<()> {
        self.0.write(frame).map_err(of_format)
    }

    fn write_owned(&mut self, frame: Frame) -> io::Result<()> {
        self.0.write_owned(frame).map_err(of_format)
    }

    fn finish(&mut self) -> io::Result<()> {
        self.0.finish().map_err(of_format)
    }

    fn finish_incomplete(&mut self) -> io::Result<()> {
        self.0.finish_incomplete().map_err(of_format)
    }

    fn set_track_timing(&mut self, track: usize, timing: TrackTiming) -> io::Result<()> {
        self.0.set_track_timing(track, timing).map_err(of_format)
    }

    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> io::Result<bool> {
        self.0.set_codec_private(track, data).map_err(of_format)
    }

    fn undelivered_streams(&self) -> Vec<usize> {
        self.0.undelivered_streams()
    }
}

/// Progressive MP4 sink. Owns a seekable writer so it can seek back to patch the
/// `mdat` size once all samples are written. The writes are small: pass a buffered writer.
pub type Mp4Sink<W> = Container<mp4::Mp4Sink<W>>;

impl<W: Write + Seek> Mp4Sink<W> {
    /// Create for writing `title`; fails when MP4 can carry none of its video.
    pub fn create(writer: W, title: &DiscTitle) -> io::Result<Self> {
        Self::of(mp4::Mp4Sink::create(writer, title))
    }
}

/// `mpg://`: an ISO/IEC 13818-1 program stream.
pub type MpgSink<W> = Container<mpeg::MpgSink<W>>;

impl<W: Write + Send> MpgSink<W> {
    /// Create for writing `title`; `Error::MpgNoVideoTrack` when no carriable video is left.
    pub fn create(writer: W, title: &DiscTitle) -> io::Result<Self> {
        Self::of(mpeg::MpgSink::create(writer, title))
    }
}

/// BD transport stream write sink with embedded FMKV metadata
/// header.
pub type M2tsStream = Container<mpeg::M2tsStream>;

impl M2tsStream {
    /// Create for writing PES frames → BD-TS output.
    /// Writes FMKV metadata header, then muxes PES frames into BD transport stream.
    /// Dropped from the output and listed by `undelivered_streams`: LPCM that BD LPCM can't carry
    /// (e.g. 44.1 kHz DVD), AAC whose config ADTS can't express, MPEG-2 extension tracks,
    /// VC-1 Simple/Main (WMV3) video, and tracks with no free PID.
    pub fn create(writer: impl Write + Send + 'static, title: &DiscTitle) -> io::Result<Self> {
        // Unconditional: without a header a zero-stream title would read back as a
        // non-FMKV file (read_header → Ok(None) → PMT fallback). Empty array is valid.
        Self::of(mpeg::M2tsStream::create_after(writer, title, |written| {
            let mut header = Vec::new();
            meta::write_header(&mut header, &meta::M2tsMeta::from_title(written))?;
            Ok(header)
        }))
    }
}

#[cfg(test)]
#[path = "container_tests.rs"]
mod tests;
