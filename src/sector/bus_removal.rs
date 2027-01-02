//! The bus-encryption removal of the crate `aacs`, and the refusal to write an image that would
//! keep bus-encrypted sectors.

use crate::error::{Error, Result};

use super::SectorSource;

pub(crate) use ::aacs::bus_removal::{BusGate, debus_read};
pub use ::aacs::bus_removal::{BusMap, BusStage, UnmappedStreamFile};

/// Refuse a whole-disc image (`iso://`, sweep, patch) read through `reader`
/// when its bus map could not locate a bus-encrypted stream file: those sectors
/// would be written still bus-encrypted as if plaintext. Names those files.
///
/// AACS BD Pre-recorded Book 0.953 §3.7 Note: "PC Host shall decrypt bus-encrypted
/// Clip AV stream file and hand it over to the application." An unlocated file cannot be.
/// Per spec; do not change without a spec citation proving otherwise.
pub fn ensure_image_debussable(reader: &dyn SectorSource) -> Result<()> {
    unmapped_error(reader.unmapped_stream_files())
}

// Unmapped stream files named and logged one by one; no disc has so many. The rest are kept too,
// under one shared name.
pub(crate) const MAX_NAMED_UNMAPPED: usize = 1000;

/// `Err(`[`Error::BusStreamUnmapped`]`)` naming the files in `unmapped` as `path (cause)`,
/// or `Ok` when empty.
pub(crate) fn unmapped_error(unmapped: &[UnmappedStreamFile]) -> Result<()> {
    if unmapped.is_empty() {
        return Ok(());
    }
    let files: Vec<String> = unmapped
        .iter()
        .take(MAX_NAMED_UNMAPPED + 1) // past the named ones all share one name
        .map(|u| format!("{} ({})", u.path, u.cause))
        .collect();
    Err(Error::BusStreamUnmapped {
        files: files.join(", "),
    })
}

// Shared across every module's "wrappers forward `unmapped_stream_files`" test.
#[cfg(test)]
#[path = "bus_removal_test_support_tests.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "bus_removal_tests.rs"]
mod tests;
