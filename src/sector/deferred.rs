//! What a decrypting reader blanked, counted once the read it happened in has succeeded.
//!
//! A reader that makes one read of several, or that may repeat it, [`hold`]s the counts made on
//! its thread and commits them with the read; a failed read counts nothing.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Sectors in one 6144-byte unit, the unit blanked data is reported in.
pub(crate) const UNIT_SECTORS: u64 = crate::aacs::content::ALIGNED_UNIT_SECTORS as u64;

/// Sectors a decrypting reader blanked. An AACS unit is three; an HD DVD pack is one.
#[derive(Clone, Default)]
pub(crate) struct Blanked(Arc<Counts>);

#[derive(Default)]
struct Counts {
    sectors: AtomicU64,
    // One past the LBA of the unit that ended the last read, if that read blanked it; else 0.
    tail: AtomicU64,
}

impl Blanked {
    fn add(&self, sectors: u64) {
        self.0.sectors.fetch_add(sectors, Ordering::Relaxed);
    }

    /// The loss in 6144-byte units, rounded up.
    pub(crate) fn units(&self) -> u64 {
        self.0
            .sectors
            .load(Ordering::Relaxed)
            .div_ceil(UNIT_SECTORS)
    }

    /// The loss in bytes.
    pub(crate) fn bytes(&self) -> u64 {
        self.0.sectors.load(Ordering::Relaxed) * crate::consts::SECTOR_BYTES as u64
    }

    /// Note the blanked unit that ended a read (`None`: it ended with none) and give back the
    /// one noted before it. A [`Hold`] that is dropped restores it.
    pub(crate) fn swap_tail(&self, tail: Option<u32>) -> Option<u32> {
        let new = tail.map_or(0, |t| u64::from(t) + 1);
        let old = self.0.tail.swap(new, Ordering::Relaxed);
        if old != new {
            HELD.with(|h| {
                if let Some(held) = h.borrow_mut().as_mut() {
                    held.tails.push((self.clone(), old));
                }
            });
        }
        old.checked_sub(1).map(|t| t as u32)
    }
}

// What one caller's read blanked so far, and the tails to put back if it fails.
#[derive(Default)]
struct Held {
    counts: Vec<(Blanked, Option<crate::ctx::Ctx>, u32, u64)>,
    tails: Vec<(Blanked, u64)>,
}

thread_local! {
    static HELD: RefCell<Option<Held>> = const { RefCell::new(None) };
}

/// Counts made on this thread are kept back until [`commit`](Hold::commit); dropping it forgets
/// them: the read failed and will be repeated. A hold inside another does nothing.
pub(crate) struct Hold(bool);

/// Keep back this thread's blanked counts, for a read made of several reads.
pub(crate) fn hold() -> Hold {
    HELD.with(|h| {
        let mut h = h.borrow_mut();
        let first = h.is_none();
        if first {
            *h = Some(Held::default());
        }
        Hold(first)
    })
}

impl Hold {
    /// The read succeeded: count what it blanked.
    pub(crate) fn commit(self) {
        if self.0
            && let Some(held) = HELD.with(|h| h.borrow_mut().take())
        {
            for (blanked, ctx, lba, sectors) in held.counts {
                report_blanked(&blanked, ctx.as_ref(), lba, sectors);
            }
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        if self.0
            && let Some(held) = HELD.with(|h| h.borrow_mut().take())
        {
            for (blanked, tail) in held.tails.into_iter().rev() {
                blanked.0.tail.store(tail, Ordering::Relaxed);
            }
        }
    }
}

/// Where a reader's blanked sectors are counted: its own tally and, if observed, the run.
#[derive(Clone)]
pub(crate) struct Tally {
    pub(crate) blanked: Blanked,
    pub(crate) ctx: Option<crate::ctx::Ctx>,
}

impl Tally {
    /// Count `sectors` blanked in a read at `lba`.
    pub(crate) fn add(&self, lba: u32, sectors: u64) {
        count_blanked(&self.blanked, self.ctx.as_ref(), lba, sectors);
    }
}

/// Count `sectors` blanked in a read at `lba` into `blanked` and, when set, the run's stats
/// and events (`UnitBlanked`). Under a [`Hold`] it waits for the commit.
pub(crate) fn count_blanked(
    blanked: &Blanked,
    ctx: Option<&crate::ctx::Ctx>,
    lba: u32,
    sectors: u64,
) {
    let kept = sectors > 0
        && HELD.with(|h| {
            h.borrow_mut().as_mut().is_some_and(|held| {
                held.counts
                    .push((blanked.clone(), ctx.cloned(), lba, sectors));
                true
            })
        });
    if !kept {
        report_blanked(blanked, ctx, lba, sectors);
    }
}

// Never called while `HELD` is borrowed: it runs the caller's events.
fn report_blanked(blanked: &Blanked, ctx: Option<&crate::ctx::Ctx>, lba: u32, sectors: u64) {
    blanked.add(sectors);
    if let (Some(ctx), 1..) = (ctx, sectors) {
        ctx.stats.add_blanked(sectors);
        ctx.emit(crate::event::Event::UnitBlanked {
            lba: u64::from(lba),
            units: sectors.div_ceil(UNIT_SECTORS),
        });
    }
}

#[cfg(test)]
#[path = "deferred_tests.rs"]
mod tests;
