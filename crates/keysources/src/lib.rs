//! Where the Unit Keys of an AACS disc come from: [`KeydbSource`] is a local `keydb.cfg`, and
//! [`OnlineSource`] a key service. Both are a [`source::KeySource`]. An application chooses and
//! orders its sources.

mod candidates;
mod error;
mod halt;
mod key_files;
mod keydb;
/// The `keydb.cfg` parser (`KeyDb`, `DiscEntry`, …). Public: parsing the keydb
/// is not secret — freemkv uses it, and so do tools that build a disc registry
/// from it (e.g. a per-disc Volume-ID index).
pub mod keydb_format;
mod keydb_index;
mod online;
mod paths;
pub mod source;
#[cfg(test)]
#[path = "fixtures_tests.rs"]
mod test_fixtures;

pub use candidates::{Candidate, Candidates, Found, Kept, Missing, Origin};
pub use error::Error;
pub use key_files::{KeyFile, KeyFiles};
pub use keydb::{KeydbSource, UpdateResult};
pub use keydb_format::{DiscEntry, KeyDb};
#[cfg(feature = "test-hooks")]
pub use online::set_last_decode_reachability;
pub use online::{
    DecodeReachability, KeyserverAnswer, KeyserverUrlRejection, OnlineSource,
    check_keyserver_url_static, clean_pasted, is_blocked_ip, take_last_decode_reachability,
    validate_keyserver_url,
};
pub use paths::{default_keydb_path, existing_keydb_path};

pub use aacs::types::UnitKey;
pub use source::{KeySource, ResolveCtx};

use std::sync::{Mutex, MutexGuard, PoisonError};

// The value under `mutex`, also after a panic elsewhere: one must not fail every later lookup.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// `N` bytes from exactly `2 * N` hex digits. The length is checked first because the shared
// parser also takes a `0x` prefix and white space.
fn exact_hex<const N: usize>(digits: &str) -> Option<[u8; N]> {
    if digits.len() != 2 * N {
        return None;
    }
    aacs::hex::parse_hex_fixed(digits)
}
