//! What [`Drive::init`](super::Drive::init) learns from the unlock its caller brings.

use std::fmt;

/// What an unlock of a drive came to. This crate has none of its own: the caller gives one to
/// [`Drive::init`](super::Drive::init).
pub struct Unlock {
    /// Name of the unlocker that ran; empty if none is for this drive.
    pub by: &'static str,
    pub outcome: UnlockOutcome,
}

pub enum UnlockOutcome {
    /// The drive is unlocked, and gave its Volume ID if it has one to give.
    Unlocked { vid: Option<[u8; 16]> },
    /// The drive is not unlocked and runs as it is sold. `claimed_by` names the unlocker that is
    /// for this drive, if there is one, and `error` says why it failed. Both go to the log.
    NotUnlocked {
        claimed_by: Option<&'static str>,
        error: Option<Box<dyn fmt::Debug>>,
    },
    /// The drive stopped answering.
    NoAnswer,
}

impl Unlock {
    /// For a caller without an unlocker.
    pub fn none() -> Self {
        Unlock {
            by: "",
            outcome: UnlockOutcome::NotUnlocked {
                claimed_by: None,
                error: None,
            },
        }
    }

    // Unlocked, and without a Volume ID that shows it.
    pub(super) fn unproven(&self) -> bool {
        matches!(self.outcome, UnlockOutcome::Unlocked { vid: None })
    }
}
