//! Whether a drive this process holds, or has just let go of, may still have its disc.
//!
//! macOS hides the medium of a drive held exclusively, and publishes it again some time after
//! the release. Until then "no medium" says nothing about the disc.

use super::DiscPresence;
use std::time::{Duration, Instant};

// How long after a release "no medium" is not believed. Longer than the wait for a faulted
// drive, short enough that a disc taken out meanwhile is soon reported.
const RELEASE_SETTLE: Duration = Duration::from_secs(10);

/// The drive this process holds or held last.
#[derive(Clone, Debug)]
pub(crate) struct HoldMark {
    /// Every name it can be asked for by: the registry selector and `diskN`.
    names: Vec<String>,
    had_disc: bool,
    released: Option<Instant>,
    /// The medium was published again after the release: from then on the system knows.
    seen_again: bool,
}

impl HoldMark {
    pub(crate) const fn new() -> Self {
        Self {
            names: Vec::new(),
            had_disc: false,
            released: None,
            seen_again: false,
        }
    }

    fn hides_disc(&self, now: Instant) -> bool {
        let recent = |at: Instant| now.saturating_duration_since(at) < RELEASE_SETTLE;
        self.had_disc && !self.seen_again && self.released.is_none_or(recent)
    }

    /// The drive is being opened under `names`; `disc_seen`: the system showed a disc in it.
    pub(crate) fn take(&mut self, names: Vec<String>, disc_seen: bool, now: Instant) {
        let same = names.iter().any(|n| self.names.contains(n));
        let had_disc = disc_seen || (same && self.hides_disc(now));
        *self = Self {
            names,
            had_disc,
            ..Self::new()
        };
    }

    /// The held drive was opened again after a fault, now as `name`.
    pub(crate) fn retake(&mut self, name: &str) {
        self.released = None;
        self.seen_again = false;
        if !self.names.iter().any(|n| n == name) {
            self.names.push(name.to_string());
        }
    }

    pub(crate) fn release(&mut self, now: Instant) {
        self.released.get_or_insert(now);
    }

    /// The disc was ejected by a command.
    pub(crate) fn eject(&mut self) {
        self.had_disc = false;
    }

    /// The presence to report for `name` when the system says `seen`.
    pub(crate) fn answer(&mut self, name: &str, seen: DiscPresence, now: Instant) -> DiscPresence {
        if !self.names.iter().any(|n| n == name) {
            return seen;
        }
        match seen {
            DiscPresence::Present => {
                self.seen_again |= self.released.is_some();
                seen
            }
            DiscPresence::Absent if self.hides_disc(now) => DiscPresence::Settling,
            _ => seen,
        }
    }
}

#[cfg(test)]
#[path = "hold_mark_tests.rs"]
mod tests;
