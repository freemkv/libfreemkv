//! Small types the writer keeps its state in.

use std::io::{self, Write};

/// Cue point for seeking.
pub(super) struct CuePoint {
    pub(super) timestamp_ticks: i64, // TimestampScale ticks
    pub(super) track: usize,
    pub(super) cluster_pos: u64, // relative to Segment start
}

/// What the frame path asks of a track, set once with the header.
#[derive(Clone, Copy)]
pub(super) struct TrackTraits {
    /// By type, not by index 0: a title can carry a second video track (a Dolby Vision
    /// enhancement layer), whose B-frame PTS steps back just as legitimately.
    pub(super) is_video: bool,
    /// Its blocks always carry a BlockDuration: the track has no DefaultDuration, and ffmpeg
    /// reports "Timestamps are unset in a packet" for a bare `SimpleBlock` (issue #52).
    pub(super) is_subtitle: bool,
    /// `S_VOBSUB`, whose SPU carries its own display duration.
    pub(super) is_vobsub: bool,
    /// It declared the `mvcC` BlockAdditionMapping, without which a `BlockAdditional` with
    /// BlockAddID 2 does not conform and is dropped.
    pub(super) has_mvc_mapping: bool,
    /// DefaultDuration in ns (0 = none).
    pub(super) default_duration_ns: u64,
}

/// Per-track state keyed by muxer track index: one slot per track instead of a hashed
/// map, since the frame path consults several on every frame. Iterates in track order.
pub(super) struct TrackMap<V> {
    slots: Vec<Option<(usize, V)>>,
    len: usize,
}

impl<V> TrackMap<V> {
    pub(super) fn new() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
        }
    }

    pub(super) fn get(&self, track: &usize) -> Option<&V> {
        self.slots.get(*track)?.as_ref().map(|(_, v)| v)
    }

    pub(super) fn get_mut(&mut self, track: &usize) -> Option<&mut V> {
        self.slots.get_mut(*track)?.as_mut().map(|(_, v)| v)
    }

    pub(super) fn insert(&mut self, track: usize, value: V) -> Option<V> {
        if self.slots.len() <= track {
            self.slots.resize_with(track + 1, || None);
        }
        let old = self.slots[track].replace((track, value)).map(|(_, v)| v);
        self.len += usize::from(old.is_none());
        old
    }

    pub(super) fn remove(&mut self, track: &usize) -> Option<V> {
        let old = self.slots.get_mut(*track)?.take().map(|(_, v)| v);
        self.len -= usize::from(old.is_some());
        old
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.slots.iter().filter_map(|s| s.as_ref().map(|(_, v)| v))
    }

    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&usize, &mut V)> {
        self.slots
            .iter_mut()
            .filter_map(|s| s.as_mut().map(|(k, v)| (&*k, v)))
    }
}

/// A `Write` over the muxer's writer that advances the muxer's logical position.
pub(super) struct Tally<'a, W> {
    pub(super) w: &'a mut W,
    pub(super) pos: &'a mut u64,
}

impl<W: Write> Write for Tally<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.w.write(buf)?;
        *self.pos += n as u64;
        Ok(n)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.w.write_all(buf)?;
        *self.pos += buf.len() as u64;
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.w.flush()
    }
}
