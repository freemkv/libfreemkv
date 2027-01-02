//! The count of what an output left out.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The damaged units an output left out. Clones share the count.
#[derive(Clone, Debug, Default)]
pub struct LostUnits(Arc<AtomicU64>);

impl LostUnits {
    pub fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}
