//! Whether a drive this process holds, or has just let go of, may still have its disc.
//!
//! macOS hides the medium of a drive held exclusively, and publishes it again some time after
//! the release. Until then "no medium" says nothing about the disc.

use super::DiscPresence;
use std::time::{Duration, Instant};

// How long after a release "no medium" is not believed. Longer than the wait for a faulted
// drive, short enough that a disc taken out meanwhile is soon reported.
pub(super) const RELEASE_SETTLE: Duration = Duration::from_secs(10);

/// The drive this process holds or held last, and those it let go of shortly before.
#[derive(Clone, Debug)]
pub(crate) struct HoldMark {
    /// Every name it can be asked for by: the registry selector and `diskN`.
    names: Vec<String>,
    had_disc: bool,
    released: Option<Instant>,
    /// The medium was published again after the release: from then on the system knows.
    seen_again: bool,
    /// Drives let go before this one whose disc may still be hidden.
    let_go: Vec<HoldMark>,
}

impl HoldMark {
    pub(crate) const fn new() -> Self {
        Self {
            names: Vec::new(),
            had_disc: false,
            released: None,
            seen_again: false,
            let_go: Vec::new(),
        }
    }

    /// Every name of the drive that is called `name`; empty if it is none of ours.
    pub(crate) fn names_with(&self, name: &str) -> Vec<String> {
        std::iter::once(self)
            .chain(&self.let_go)
            .find(|m| m.is_called(name))
            .map(|m| m.names.clone())
            .unwrap_or_default()
    }

    fn is_called(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name)
    }

    /// Whether `name` is the drive this process holds now.
    pub(crate) fn holds(&self, name: &str) -> bool {
        self.released.is_none() && self.is_called(name)
    }

    // `diskN` goes to the next disc once its drive is held; a registry name is never reused.
    fn is_same(&self, names: &[String]) -> bool {
        let registry = |n: &&String| n.starts_with("ioreg:");
        let both = names.iter().any(|n| registry(&n)) && self.names.iter().any(|n| registry(&n));
        names
            .iter()
            .filter(|n| !both || registry(n))
            .any(|n| self.is_called(n))
    }

    fn hides_disc(&self, now: Instant) -> bool {
        let recent = |at: Instant| now.saturating_duration_since(at) < RELEASE_SETTLE;
        self.had_disc && !self.seen_again && self.released.is_none_or(recent)
    }

    /// The drive is being opened under `names`; `disc_seen`: the system showed a disc in it.
    pub(crate) fn take(&mut self, names: Vec<String>, disc_seen: bool, now: Instant) {
        let mut let_go = std::mem::take(&mut self.let_go);
        let_go.push(std::mem::replace(self, Self::new()));
        let had_disc = disc_seen
            || let_go
                .iter()
                .any(|m| m.is_same(&names) && m.hides_disc(now));
        let_go.retain(|m| m.released.is_some() && !m.is_same(&names) && m.hides_disc(now));
        *self = Self {
            names,
            had_disc,
            let_go,
            ..Self::new()
        };
    }

    /// An open failed: back to `before`. What was learned meanwhile of the drives let go stays.
    pub(crate) fn put_back(&mut self, mut before: HoldMark) {
        let seen = |m: &HoldMark| {
            let mut now = self.let_go.iter();
            now.any(|l| l.seen_again && l.is_same(&m.names))
        };
        let seen_itself = seen(&before);
        before.seen_again |= seen_itself;
        for m in &mut before.let_go {
            m.seen_again |= seen(m);
        }
        *self = before;
    }

    /// The held drive was opened again after a fault, now as `name`.
    pub(crate) fn retake(&mut self, name: &str) {
        self.released = None;
        self.seen_again = false;
        if !self.is_called(name) {
            self.names.push(name.to_string());
        }
    }

    pub(crate) fn release(&mut self, now: Instant) {
        self.released.get_or_insert(now);
    }

    /// The drive answered as only one with a disc does.
    pub(crate) fn note_disc(&mut self) {
        self.had_disc = true;
    }

    /// The disc was ejected by a command.
    pub(crate) fn eject(&mut self) {
        self.had_disc = false;
    }

    /// The presence to report for `name` when the system says `seen`.
    pub(crate) fn answer(&mut self, name: &str, seen: DiscPresence, now: Instant) -> DiscPresence {
        if !self.is_called(name) {
            let earlier = self.let_go.iter_mut().find(|m| m.is_called(name));
            return earlier.map_or(seen, |m| m.answer(name, seen, now));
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
