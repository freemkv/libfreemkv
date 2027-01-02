//! Where the `keydb.cfg` lives: next to the executable, and nowhere else.
//!
//! freemkv is portable, so there is no fallback to a folder of the operating system.
//! `--keydb PATH` bypasses this module.

use std::path::PathBuf;

/// Where a downloaded keydb is written: `<dir of current exe>/keydb.cfg`. `None` only when the
/// executable's own directory can't be determined.
pub fn default_keydb_path() -> Option<PathBuf> {
    Some(std::env::current_exe().ok()?.parent()?.join("keydb.cfg"))
}

/// [`default_keydb_path`] when a file exists there: the keydb to read, if any.
pub fn existing_keydb_path() -> Option<PathBuf> {
    default_keydb_path().filter(|p| p.exists())
}

#[cfg(test)]
#[path = "paths_tests.rs"]
mod tests;
