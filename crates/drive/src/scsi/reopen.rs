//! Which drive to reopen after a transport fault, and how long to look for it.
//!
//! A fault can take a drive off the bus for seconds, and it comes back under another device
//! number or registry entry. Another drive opened in its place would feed a rip the wrong
//! disc, which is worse than giving up. So [`ReopenTarget`] remembers from open time what
//! tells the drive from the others present. It is found again where it was, or anywhere by a
//! serial number no other drive shares; else it counts as lost.
//!
//! Two swaps cannot be told from a return: a drive of the same model without a serial number
//! put into the lost one's port, and one with the same (cloned) number attached after the fault.
//! On macOS both bays of one USB enclosure are one port and one number, so a second drive that
//! appears there after the open, while the first is gone for good, is the first case too.
//!
//! Only what the system already knows is compared: a bridge that just faulted is sent no
//! command to ask who it is. The rules hold on every platform and are tested on all of them.

use crate::error::Result;
use crate::halt::Halt;
use std::time::{Duration, Instant};

// The longest a command after a fault waits for the drive; never longer than its own timeout.
const REOPEN_BUDGET: Duration = Duration::from_secs(8);
const REOPEN_POLL_INTERVAL: Duration = Duration::from_millis(250);
// Bound of the one attempt a command makes once a wait for the drive was spent.
const SPENT_ATTEMPT_LIMIT: Duration = Duration::from_secs(1);

/// The wait [`reopen_within`] gets under a command with this timeout.
pub(crate) fn reopen_budget(timeout_ms: u32) -> Duration {
    REOPEN_BUDGET.min(Duration::from_millis(u64::from(
        super::effective_timeout_ms(timeout_ms),
    )))
}

/// One optical drive as the system describes it. Text the system does not have is empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SeenDrive {
    /// What the platform opens it by now (`sg3`, `ioreg:4295000001`).
    pub(crate) node: String,
    /// The system's own number for this one attachment: another one after the drive was away.
    /// Empty where it is not known.
    pub(crate) entry: String,
    /// The port it is plugged into. Never a number the system hands to the next drive.
    pub(crate) place: String,
    pub(crate) vendor: String,
    pub(crate) model: String,
    pub(crate) firmware: String,
    pub(crate) serial: String,
}

impl SeenDrive {
    fn same_model(&self, other: &Self) -> bool {
        self.vendor == other.vendor && self.model == other.model && self.firmware == other.firmware
    }

    fn same_identity(&self, other: &Self) -> bool {
        self.same_model(other) && self.serial == other.serial
    }

    fn is_nameless(&self) -> bool {
        self.vendor.is_empty() && self.model.is_empty()
    }

    // Nothing known rules out that the two are one drive: a missing name or serial proves
    // nothing.
    fn could_be(&self, other: &Self) -> bool {
        (self.same_model(other) || self.is_nameless() || other.is_nameless())
            && (self.serial == other.serial || self.serial.is_empty() || other.serial.is_empty())
    }

    fn at_same_place(&self, other: &Self) -> bool {
        !self.place.is_empty() && self.place == other.place
    }

    /// The drive never went away: this is the attachment `other` was.
    pub(crate) fn is_same_attachment(&self, other: &Self) -> bool {
        !self.entry.is_empty() && self.entry == other.entry
    }
}

/// The drive a transport was opened on, and whether another one could pass for it. The
/// default knows nothing about its drive and so never finds it.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReopenTarget {
    drive: SeenDrive,
    /// A second drive that could pass for this one was seen, or could not be ruled out. From
    /// then on a serial number proves nothing, so only the same place counts.
    twin_seen: bool,
}

impl ReopenTarget {
    /// `drive` as it was opened, among the drives `present` then (itself included or not).
    pub(crate) fn new(mut drive: SeenDrive, present: &[SeenDrive]) -> Self {
        let is_self = |d: &SeenDrive| d.at_same_place(&drive) || d.node == drive.node;
        let twin_seen = present.iter().any(|d| !is_self(d) && d.could_be(&drive));
        // A place two drives share tells neither from the other.
        let shared = present.iter().filter(|d| d.at_same_place(&drive)).count() > 1;
        if shared {
            drive.place.clear();
        }
        Self {
            drive,
            twin_seen: twin_seen || shared,
        }
    }

    /// Look for a twin when a fault is reported, before anything waits: one attached since the
    /// open would later be the only match. `None`: the list could not be read, so there may be
    /// one.
    pub(crate) fn note_present(&mut self, present: Option<&[SeenDrive]>) {
        let is_twin = |d: &SeenDrive| {
            d.could_be(&self.drive)
                && !d.at_same_place(&self.drive)
                && !d.is_same_attachment(&self.drive)
        };
        let twin = present.is_none_or(|list| list.iter().any(is_twin));
        self.twin_seen |= twin;
    }

    /// The faulted drive among those `present`, or `None` while it is not there or cannot be
    /// told from another one.
    pub(crate) fn find(&mut self, present: &[SeenDrive]) -> Option<SeenDrive> {
        let alike: Vec<&SeenDrive> = present.iter().filter(|d| d.could_be(&self.drive)).collect();
        self.twin_seen |= alike.len() > 1;

        // Named by its attachment, and in no contradiction with the rest.
        let same = |d: &&SeenDrive| {
            d.is_same_attachment(&self.drive)
                && d.same_identity(&self.drive)
                && (self.drive.place.is_empty() || d.at_same_place(&self.drive))
        };
        if let Some(d) = present.iter().find(same) {
            return Some(d.clone());
        }

        let mut in_place = present.iter().filter(|d| d.at_same_place(&self.drive));
        if let (Some(d), None) = (in_place.next(), in_place.next())
            && d.same_identity(&self.drive)
        {
            return Some(d.clone());
        }
        // Elsewhere only a serial number names it: without one, the only match may be a drive
        // attached after the fault while this one is gone for good.
        let named = !self.drive.is_nameless() && !self.drive.serial.is_empty();
        match alike[..] {
            [d] if named && !self.twin_seen && d.same_identity(&self.drive) => Some(d.clone()),
            _ => None,
        }
    }

    /// The drive was reopened as `drive`, which [`find`](Self::find) returned.
    pub(crate) fn moved_to(&mut self, mut drive: SeenDrive) {
        // A place that two drives share stays unknown: it would name the other one.
        if self.twin_seen && self.drive.place.is_empty() {
            drive.place.clear();
        }
        self.drive = drive;
    }

    /// Whether `drive`, which [`find`](Self::find) returned, went away and came back.
    pub(crate) fn came_back(&self, drive: &SeenDrive) -> bool {
        !drive.is_same_attachment(&self.drive)
    }

    /// What the drive was last opened by.
    #[cfg(any(target_os = "macos", test))]
    pub(crate) fn node(&self) -> &str {
        &self.drive.node
    }
}

/// Make `attempt`s at reopening a faulted drive until one finds it (`Some`), `budget` is over
/// (`None`, and `spent` is set) or a Stop ends the wait (`Halted`). Each is told how long it
/// may take. Without a token nothing could end the wait, and a wait once spent is not
/// repeated by every later command: both make one attempt, so a drive that returns later
/// still works again.
pub(crate) fn reopen_within<T>(
    budget: Duration,
    spent: &mut bool,
    halt: Option<&Halt>,
    mut attempt: impl FnMut(Duration) -> Result<Option<T>>,
) -> Result<Option<T>> {
    let Some(halt) = halt.filter(|_| !*spent) else {
        return attempt(if *spent {
            budget.min(SPENT_ATTEMPT_LIMIT)
        } else {
            budget
        });
    };
    let started = Instant::now();
    loop {
        halt.check()?;
        if let Some(found) = attempt(budget.saturating_sub(started.elapsed()))? {
            return Ok(Some(found));
        }
        let left = budget.saturating_sub(started.elapsed());
        if left.is_zero() {
            *spent = true;
            return Ok(None);
        }
        halt.wait(REOPEN_POLL_INTERVAL.min(left))?;
    }
}

#[cfg(test)]
#[path = "reopen_tests.rs"]
mod tests;
