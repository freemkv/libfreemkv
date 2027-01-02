//! Waits that end with the caller's stop flag.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

use crate::Error;

/// How often a wait looks at the flag.
pub(crate) const WAIT_SLICE: Duration = Duration::from_millis(20);

pub(crate) fn is_set(halt: &AtomicBool) -> bool {
    halt.load(Ordering::Acquire)
}

/// [`Error::Halted`] once the flag is set.
pub(crate) fn check(halt: &AtomicBool) -> Result<(), Error> {
    if is_set(halt) {
        return Err(Error::Halted);
    }
    Ok(())
}

/// What comes through `rx`, or `None` when the sending side is gone.
pub(crate) fn recv<T>(halt: &AtomicBool, rx: &Receiver<T>) -> Result<Option<T>, Error> {
    loop {
        check(halt)?;
        match rx.recv_timeout(WAIT_SLICE) {
            Ok(item) => return Ok(Some(item)),
            Err(RecvTimeoutError::Disconnected) => return Ok(None),
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

#[cfg(test)]
#[path = "halt_tests.rs"]
mod tests;
