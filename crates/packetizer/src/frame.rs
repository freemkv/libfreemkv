//! The packet a parser takes, the frame that comes out, and where frames come from and go.

use crate::mux::codec::{AccessUnit, PictureInfo};

/// A reassembled PES packet with timestamp info.
#[derive(Debug, Clone)]
pub struct Packet {
    /// MPEG-TS PID this packet belongs to.
    pub pid: u16,
    /// Presentation timestamp in 90kHz ticks (if present).
    pub pts: Option<i64>,
    /// Decode timestamp in 90kHz ticks (if present).
    pub dts: Option<i64>,
    /// Elementary stream data (video frame, audio frame, subtitle segment, etc.).
    pub data: Vec<u8>,
    /// Source position of this PES's first ES byte, stamped at the demux seam
    /// from the producer's known stream offset. `None` when the demuxer was fed
    /// without a base offset (callers that don't need provenance).
    pub source: Option<SourcePos>,
    /// True when one or more packets for this stream were lost before this PES —
    /// a continuity break (CC gap, zeroed stretch or short PES) on a tracked PID,
    /// or an externally-authored NULL-TS concealment marker (the mux itself no
    /// longer emits such markers). This PES is the FIRST whose data is entirely
    /// after the gap: a mid-frame loss drops the truncated partial and flags the
    /// next complete PES; a loss on a PES boundary flags the PES starting after
    /// it. Inter-coded video may reference lost data up to the next IRAP/IDR;
    /// codec-parse consumers should drop forward to the next keyframe.
    pub discontinuity: bool,
}

/// Where a unit's first byte came from in the SOURCE address space.
///
/// `byte` is the absolute byte offset of the unit's first byte within the
/// source stream the producer emits (the decrypted sector stream / ISO);
/// `sector` is that offset's 2048-byte logical sector (`byte / 2048`). One
/// value, **stamped once at the demux seam and propagated unchanged** through
/// every pipeline stage to the emitted frame — no stage recomputes it. This is
/// the load-bearing column for a frame-accurate source index (random-access
/// position) and is reusable for loss-to-timestamp mapping and seek indexing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourcePos {
    /// Source logical sector (2048-byte) of the unit's first byte.
    pub sector: u64,
    /// Absolute source byte offset of the unit's first byte.
    pub byte: u64,
}

impl SourcePos {
    /// Build a `SourcePos` from an absolute source byte offset, deriving the
    /// 2048-byte sector. The single construction helper — callers stamp the
    /// byte offset they know and the sector follows, so the two never disagree.
    pub fn at_byte(byte: u64) -> Self {
        Self {
            sector: byte / 2048,
            byte,
        }
    }
}

/// One frame of elementary stream data.
#[derive(Debug, Clone)]
pub struct Frame {
    /// Track index (0-based, matches stream info track order).
    pub track: usize,
    /// Presentation timestamp in nanoseconds.
    pub pts: i64,
    /// True if this is a keyframe (IDR for video).
    pub keyframe: bool,
    /// Raw elementary stream data (NAL units, audio samples, etc).
    pub data: Vec<u8>,
    /// Optional duration in nanoseconds, set by any parser that knows it (MPEG-2 pictures, PGS
    /// display sets): it does not mark a subtitle. The MKV muxer writes `BlockDuration` from it.
    /// On the PES wire (network://, stdio://) 8 bytes little-endian, `u64::MAX` for `None`.
    pub duration_ns: Option<u64>,
    /// Matroska DiscardPadding in nanoseconds: positive trims the end, negative
    /// trims the beginning. On the PES wire only for FMKV header v2 streams.
    pub discard_padding_ns: i64,
    /// Byte-exact source provenance of this frame's first byte, stamped at the
    /// demux seam. `None` for synthetic sources / the `skip_parse` path and for
    /// the `deserialize` (network/stdio) hop — NOT serialized on the wire.
    pub source: Option<SourcePos>,
    /// Codec-agnostic per-picture coding info (field order / type / pulldown),
    /// set by the video parser; `None` for audio/subtitle frames, codecs that
    /// do not yet fill it, and the deserialize hop. The muxer reads it through
    /// the `crate::mux::codec::PictureInfo` accessors to stamp `FieldOrder` /
    /// `DefaultDuration` — never re-deriving from the bitstream.
    pub coding: Option<PictureInfo>,
}

impl Frame {
    /// The access unit `unit` of track `track`.
    pub(crate) fn from_unit(track: usize, unit: AccessUnit) -> Self {
        Self {
            discard_padding_ns: 0,
            track,
            pts: unit.pts_ns,
            keyframe: unit.keyframe,
            data: unit.data,
            duration_ns: unit.duration_ns,
            source: unit.source,
            coding: unit.coding,
        }
    }
}

/// Decoder delay and seek preroll retained across container remuxing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TrackTiming {
    /// Nanoseconds of decoder delay, applied by the container's consumer.
    pub codec_delay_ns: u64,
    /// Nanoseconds of decoding required before a seek target.
    pub seek_preroll_ns: u64,
}

/// Where PES frames come from (pipeline design §2.2): an opened input's title (its
/// [`DiscTitle`](crate::disc::DiscTitle) track table) and its frames. Built by
/// [`crate::input`] / [`crate::open_source`] for every input scheme.
///
/// `Send` so a source can move to the mux's producer thread.
pub trait FrameSource: Send {
    /// Read the next frame, or `Ok(None)` at end of stream.
    fn read(&mut self) -> std::io::Result<Option<Frame>>;

    /// Whether the next [`read`](Self::read) returns a frame it already holds, so it cannot wait,
    /// fail or end. The default, `false`, is always right.
    fn has_buffered(&self) -> bool {
        false
    }

    /// The title being read: its tracks, codec setup, chapters. Stable across reads.
    fn info(&self) -> &crate::disc::DiscTitle;

    /// Container timing metadata, indexed in the same order as `info().streams`.
    fn track_timing(&self, _track: usize) -> TrackTiming {
        TrackTiming::default()
    }

    /// Codec initialization data for a track (SPS/PPS, AC-3 fscod, etc.).
    /// `None` for tracks that don't need codec_private (raw passthrough).
    fn codec_private(&self, _track: usize) -> Option<Vec<u8>> {
        None
    }

    /// True when `codec_private` is available for every primary video track and every Blu-ray
    /// picture-in-picture video, AAC and LPCM track (these bounded by a short wait and EOF);
    /// callers buffer input frames until then, since some formats (MKV) cannot write a track
    /// header without it.
    fn headers_ready(&self) -> bool {
        true
    }

    /// `(track, frames)` for tracks whose in-band codec config changed after the track header
    /// was fixed (e.g. AAC stereo↔5.1). Those frames keep the first config, except
    /// LPCM, whose changed frames are dropped. Empty when none.
    fn config_changes(&self) -> Vec<(usize, u64)> {
        Vec::new()
    }

    /// Cumulative count of read errors the source skipped past (zero-filled bad sectors,
    /// blanked damaged units, frames the resync gate dropped, units a codec parser lost to
    /// damage, access units the assembler cut or discarded at its size limits, program stream
    /// packets dropped or cut short, a program stream's video it could not carry, moves of an
    /// HD DVD's main video to another stream_id, playlist showings of a clip that is read only
    /// once).
    fn errors(&self) -> u64 {
        0
    }

    /// Cumulative bytes actually skipped (zero-filled) past read errors. Distinct from
    /// [`errors`](Self::errors), which counts skip *events*: one AACS skip covers a whole
    /// 6144-byte unit, so consumers estimating lost time scale by this byte count.
    fn lost_bytes(&self) -> u64 {
        0
    }
}

/// Where PES frames go (pipeline design §2.2): a container or wire writer, opened by
/// [`crate::output`] for every output scheme with the title it writes.
///
/// `Send` so a sink can move to the mux's write consumer thread.
pub trait FrameSink: Send {
    /// Write a frame.
    fn write(&mut self, frame: &Frame) -> std::io::Result<()>;

    /// Write a frame the caller no longer needs. Same output as [`write`](Self::write);
    /// sinks that keep or transform frame data override it to move the payload instead
    /// of copying it. Default: `write(&frame)`.
    fn write_owned(&mut self, frame: Frame) -> std::io::Result<()> {
        self.write(&frame)
    }

    /// Finalize: flush buffered frames, write any container index (MKV `Cues`), close the
    /// underlying file/socket.
    fn finish(&mut self) -> std::io::Result<()>;

    /// End a sink whose producer failed or was stopped before the end of the title.
    /// Default: [`finish`](Self::finish) (a file keeps its partial output); a wire sink
    /// overrides it so its receiver sees a failure, not a clean end.
    fn finish_incomplete(&mut self) -> std::io::Result<()> {
        self.finish()
    }

    /// Set timing before the first frame is written. Carried by `mkv://` and the
    /// FMKV `network://` / `stdio://` wire. The other outputs have no field for it: the mux
    /// takes the codec delay off their timestamps, and they keep the no-op default.
    fn set_track_timing(&mut self, _track: usize, _timing: TrackTiming) -> std::io::Result<()> {
        Ok(())
    }

    /// Supply a codec_private that resolved after the header was written. `Ok(true)` when the
    /// sink recorded it; `Ok(false)` (the default) leaves the track without one, and the mux
    /// reports it.
    fn set_codec_private(&mut self, _track: usize, _data: &[u8]) -> std::io::Result<bool> {
        Ok(false)
    }

    /// `info().streams` indices this sink planned to carry but could not put in the finished
    /// container, or wrote unplayable, valid after [`finish`](Self::finish): `mp4://` audio
    /// with no usable description, `m2ts://` LPCM or AAC that BD-TS cannot carry, `demux://`
    /// AAC or Opus it cannot frame, video that never reached a keyframe (`m2ts://`, `mpg://`),
    /// a sound or video track whose every frame was left out (`mkv://`, `mpg://`, `demux://`),
    /// and an MPEG-2 multichannel extension track whose packets arrived (every sink with no
    /// mapping for it). Tracks the plan already left out are in [`crate::fit_report`], not here.
    fn undelivered_streams(&self) -> Vec<usize> {
        Vec::new()
    }
}

// The body of a `finish()` that must not run twice: `run` the first time, then the same outcome
// again, a failure as `StreamClosed`. `ended` is where the sink records it.
pub fn finish_once<S>(
    sink: &mut S,
    ended: fn(&mut S) -> &mut Option<bool>,
    run: fn(&mut S) -> std::io::Result<()>,
) -> std::io::Result<()> {
    if let Some(ok) = *ended(sink) {
        return ok
            .then_some(())
            .ok_or_else(|| crate::error::Error::StreamClosed.into());
    }
    *ended(sink) = Some(true);
    let r = run(sink);
    *ended(sink) = Some(r.is_ok());
    r
}
