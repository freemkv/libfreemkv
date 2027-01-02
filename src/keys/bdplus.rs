//! The BD+ files of a disc, for a key source that asks for them
//! ([`ResolveCtx::bdplus_files`](crate::keysource::ResolveCtx::bdplus_files)).

use super::evidence::{FS_BATCH_SECTORS, buffered_filesystem};
use crate::error::{Error, Result};
use crate::keysource::DiscFile;
use crate::sector::SectorSource;

/// The most bytes of BD+ files handed over.
const MAX_BYTES: usize = 256 << 20;

/// Every `*.svm` directly in `BDSVM`, unchanged, in name order; empty when the disc has none.
/// An error when one of them, or the folder's list, cannot be read whole.
pub(crate) fn files(reader: &mut dyn SectorSource, capacity: u32) -> Result<Vec<DiscFile>> {
    let start = std::time::Instant::now();
    let mut reader = crate::udf::BufferedSectorReader::new(reader, FS_BATCH_SECTORS);
    let fs = buffered_filesystem(&mut reader, capacity)?;
    let dir = fs.find_dir("/BDSVM");
    if let Some(sector) = fs.cut_short(dir.unwrap_or(&fs.root)) {
        return Err(Error::unread(sector));
    }
    let mut left = MAX_BYTES;
    let mut files = Vec::new();
    for entry in dir.into_iter().flat_map(|d| &d.entries) {
        let svm = entry.name.rsplit_once('.');
        if entry.is_dir || !svm.is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("svm")) {
            continue;
        }
        // One byte more than there is room for, so that a file that is too long shows.
        let data = fs.read_entry_limited(&mut reader, entry, Some(left + 1))?;
        left = left.checked_sub(data.len()).ok_or_else(|| {
            tracing::warn!(target: "freemkv::keys", max_bytes = MAX_BYTES, "the disc's BD+ files are too large to hand over");
            Error::unread(fs.partition_start())
        })?;
        files.push((entry.name.clone(), data));
    }
    files.sort();
    tracing::info!(
        target: "freemkv::keys",
        phase = "bdplus_files",
        files = files.len(),
        bytes = MAX_BYTES - left,
        elapsed_ms = start.elapsed().as_millis() as u64,
        "BD+ files read for a key source"
    );
    Ok(files)
}
