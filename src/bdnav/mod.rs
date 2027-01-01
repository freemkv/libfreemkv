//! BD/UHD HDMV navigation resolver — "mimic a real player" for main-feature
//! title selection. It reads `/BDMV/index.bdmv` + `/BDMV/MovieObject.bdmv` and
//! runs a faithful, bounded HDMV navigation VM to find the playlist the disc's
//! own First-Play navigation plays as the feature.
//!
//!
//! Contract: read-only, bounded, and never panics or hard-fails.

pub(crate) mod bdjo;
pub(crate) mod index;
pub(crate) mod mobj;
pub(crate) mod vm;

use crate::error::Error;
use crate::sector::SectorSource;
use crate::udf::UdfFs;

pub(super) fn be_u16(d: &[u8], o: usize) -> Option<u16> {
    Some(u16::from_be_bytes([*d.get(o)?, *d.get(o + 1)?]))
}

// Resolve the playlist id First-Play navigation plays as the feature, among ids the caller
// marks as feature candidates (`is_feature_candidate`). Returns `None` for BD-J discs,
// malformed nav data, or non-convergence.
pub(crate) fn resolve_feature(
    reader: &mut dyn SectorSource,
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
        tracing::warn!(target: "freemkv::scan", "bdnav: the navigation resolver panicked; the main title is ranked without it");
        None
    })
}

fn resolve_inner(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    is_feature_candidate: &dyn Fn(u16) -> bool,
) -> Option<u16> {
    let index = nav_file(reader, udf, "/BDMV/index.bdmv", index::parse)?;
    let mobjs = nav_file(reader, udf, "/BDMV/MovieObject.bdmv", mobj::parse)?;
    vm::resolve(&index, &mobjs, is_feature_candidate)
}

// Reads and parses one navigation file. `None` is logged, except for a file that is not there
// (a bare tree) and a Stop.
fn nav_file<T>(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    path: &str,
    parse: impl Fn(&[u8]) -> Option<T>,
) -> Option<T> {
    match udf.read_file(reader, path) {
        Ok(data) => {
            let parsed = parse(&data);
            if parsed.is_none() {
                tracing::warn!(target: "freemkv::scan", path, "bdnav: navigation file does not parse; the main title is ranked without it");
            }
            parsed
        }
        Err(Error::UdfNotFound { .. } | Error::Halted) => None,
        Err(e) => {
            tracing::warn!(target: "freemkv::scan", path, code = e.code(), "bdnav: navigation file unreadable; the main title is ranked without it");
            None
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
