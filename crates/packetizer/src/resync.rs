//! B1 drop-to-IRAP gate: keep a muxed elementary stream decode-clean across a mid-stream gap
//! (lost packets, a continuity break, a blanked damaged unit).
//!
//! After a packet-loss gap, inter-coded video frames referencing the lost
//! frame would fault a decoder, so this gate drops forward past a gap on a
//! video track until the next IRAP/IDR keyframe and resumes there.
//!
//! Audio/subtitle frames are independently decodable, so the gate is a no-op for them;
//! TrueHD/MLP is the one exception and is handled in [`crate::codec::truehd`] instead.

/// Per-track keyframe-resync state. One gate per elementary stream; a video
/// track's gate stays "armed" from a discontinuity until the next keyframe.
#[derive(Debug, Default)]
pub struct ResyncGate {
    /// True while dropping post-gap inter-coded frames until the next keyframe.
    armed: bool,
    /// Count of frames dropped in the CURRENT armed run. Reset at each resync,
    /// so it answers "how expensive was this gap" and nothing else.
    dropped: u64,
    /// Every frame dropped across all runs, for reporting loss: not reset on resync, as
    /// `dropped` is.
    dropped_total: u64,
}

impl ResyncGate {
    /// A gate that lets everything through until the first gap.
    pub fn new() -> Self {
        Self::default()
    }

    /// Decide whether a parsed frame should be EMITTED (`true`) or DROPPED (`false`). Video arms
    /// on discontinuity, drops until the next keyframe.
    pub fn admit(&mut self, is_video: bool, discontinuity: bool, keyframe: bool) -> bool {
        if !is_video {
            return true;
        }
        self.armed |= discontinuity;
        if !self.armed {
            return true;
        }
        if keyframe {
            self.armed = false;
            self.dropped = 0;
        } else {
            self.dropped += 1;
            self.dropped_total += 1;
        }
        keyframe
    }

    /// Frames dropped so far in the CURRENT armed run (0 when not armed / just
    /// resynced). Lets the consumer log the resync cost once at the keyframe.
    pub fn dropped_in_run(&self) -> u64 {
        self.dropped
    }

    /// Every frame this gate has dropped, across all armed runs. Survives
    /// resync, so it is the number a caller reports loss from.
    pub fn dropped_total(&self) -> u64 {
        self.dropped_total
    }

    /// Whether the gate is currently dropping frames (armed, awaiting keyframe).
    pub fn is_armed(&self) -> bool {
        self.armed
    }
}

#[cfg(test)]
#[path = "resync_tests.rs"]
mod tests;
