//! What a Blu-ray or UHD plays when it is put in a player: its index, its navigation programs and
//! its BD-J objects, read as data, and a bounded interpreter of the programs.

pub mod bdjo;
pub mod index;
pub mod mobj;
pub(crate) mod vm;

use udf::SectorRead;
use udf::UdfFs;

/// The number of the playlist that First Play leads to, among those that `is_feature` accepts: a
/// film and not a logo or trailer. `None` for a disc that starts a Java program, for damaged navigation
/// files, and when the programs come to no end or depend on a setting of the player.
///
/// It reads `/BDMV/index.bdmv` and `/BDMV/MovieObject.bdmv`. It never panics.
pub fn first_play(
    reader: &mut dyn SectorRead,
    fs: &UdfFs,
    is_feature: impl Fn(u16) -> bool,
) -> Option<u16> {
    // Belt-and-suspenders: the parsers and VM are written panic-free and bounded,
    // but a navigation resolver must NEVER take down a scan — swallow any
    // unexpected panic and abstain.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        resolve_inner(reader, fs, &is_feature)
    }))
    .unwrap_or_else(|_| {
        tracing::warn!(target: "menus", "bdnav: the navigation resolver panicked; the main title is ranked without it");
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
                tracing::warn!(target: "menus", path, "bdnav: navigation file does not parse; the main title is ranked without it");
            }
            parsed
        }
        Err(udf::Error::NotFound { .. }) => None,
        Err(e) if e.ends(reader) => None,
        Err(e) => {
            tracing::warn!(target: "menus", path, error = %e, "bdnav: navigation file unreadable; the main title is ranked without it");
            None
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
