//! BD/UHD HDMV navigation resolver — "mimic a real player" for main-feature
//! title selection. It reads `/BDMV/index.bdmv` + `/BDMV/MovieObject.bdmv` and
//! runs a faithful, bounded HDMV navigation VM to find the playlist the disc's
//! own First-Play navigation plays as the feature.
//!
//!
//! Contract: read-only, bounded, and never panics or hard-fails.

pub mod bdjo;
pub(crate) mod index;
pub(crate) mod mobj;
pub(crate) mod vm;

use udf::SectorRead;
use udf::UdfFs;

// Resolve the playlist id First-Play navigation plays as the feature, among ids the caller
// marks as feature candidates (`is_feature_candidate`). Returns `None` for BD-J discs,
// malformed nav data, or non-convergence.
pub fn resolve_feature(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    is_feature_candidate: impl Fn(u16) -> bool,
) -> Option<u16> {
    // Belt-and-suspenders: the parsers and VM are written panic-free and bounded,
    // but a navigation resolver must NEVER take down a scan — swallow any
    // unexpected panic and abstain.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        resolve_inner(reader, udf, &is_feature_candidate)
    }))
    .unwrap_or_else(|_| {
        tracing::warn!(target: "titles", "bdnav: the navigation resolver panicked; the main title is ranked without it");
        None
    })
}

fn resolve_inner(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    is_feature_candidate: &dyn Fn(u16) -> bool,
) -> Option<u16> {
    let index = nav_file(reader, udf, "/BDMV/index.bdmv", index::parse)?;
    let mobjs = nav_file(reader, udf, "/BDMV/MovieObject.bdmv", mobj::parse)?;
    vm::resolve(&index, &mobjs, is_feature_candidate)
}

// Reads and parses one navigation file. `None` is logged, except for a file that is not there
// (a bare tree) and the end of all reading.
fn nav_file<T>(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    path: &str,
    parse: impl Fn(&[u8]) -> Option<T>,
) -> Option<T> {
    match udf.read_file(reader, path) {
        Ok(data) => {
            let parsed = parse(&data);
            if parsed.is_none() {
                tracing::warn!(target: "titles", path, "bdnav: navigation file does not parse; the main title is ranked without it");
            }
            parsed
        }
        Err(udf::Error::NotFound { .. }) => None,
        Err(e) if e.ends(reader) => None,
        Err(e) => {
            tracing::warn!(target: "titles", path, error = %e, "bdnav: navigation file unreadable; the main title is ranked without it");
            None
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
