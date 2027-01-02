//! The BD+ files of a disc, for a key source that asks for them
//! ([`ResolveCtx::bdplus_files`](crate::keysource::ResolveCtx::bdplus_files)).

use super::evidence::{FS_BATCH_SECTORS, buffered_filesystem};
use crate::error::{Error, Result};
use crate::keysource::DiscFile;
use crate::sector::SectorSource;
use crate::udf::{BufferedSectorReader, DirEntry, UdfFs};
use std::io::{self, Cursor, Read};
use std::sync::{Arc, Mutex};

/// The most bytes of BD+ files handed over.
const MAX_BYTES: u64 = 256 << 20;

/// Every `*.svm` directly in `BDSVM`, unchanged, in name order; empty when the disc has none.
///
/// Those of an image or a folder are read when their bytes are asked for. A live drive is never
/// read behind the caller's back, so its files are read here: an error when one is damaged.
pub(crate) fn files(reader: &mut dyn SectorSource, capacity: u32) -> Result<Vec<DiscFile>> {
    if let Some(mut image) = reader.reopen() {
        let (fs, entries) = list(&mut *image, capacity)?;
        let image = Arc::new((Mutex::new(image), fs));
        let of_image = |entry: DirEntry| DiscFile {
            name: entry.name.clone(),
            bytes: entry.size,
            data: Box::new(InImage {
                image: Arc::clone(&image),
                entry,
                data: None,
            }),
        };
        return Ok(entries.into_iter().map(of_image).collect());
    }
    let start = std::time::Instant::now();
    let (fs, entries) = list(reader, capacity)?;
    let mut files = Vec::new();
    for entry in entries {
        let data = read_whole(reader, &fs, &entry)?;
        files.push(DiscFile {
            name: entry.name,
            bytes: entry.size,
            data: Box::new(Cursor::new(data)),
        });
    }
    tracing::info!(
        target: "freemkv::keys",
        phase = "bdplus_files",
        elapsed_ms = start.elapsed().as_millis() as u64,
        "the disc's BD+ files were read"
    );
    Ok(files)
}

// The file system, and its BD+ files with their real sizes. An error when the folder's list
// cannot be read whole.
fn list(reader: &mut dyn SectorSource, capacity: u32) -> Result<(UdfFs, Vec<DirEntry>)> {
    let mut reader = BufferedSectorReader::new(reader, FS_BATCH_SECTORS);
    let fs = buffered_filesystem(&mut reader, capacity)?;
    let dir = fs.find_dir("/BDSVM");
    if let Some(sector) = fs.cut_short(dir.unwrap_or(&fs.root)) {
        return Err(Error::unread(sector));
    }
    let is_svm = |e: &&DirEntry| {
        let ext = e.name.rsplit_once('.').map(|(_, ext)| ext);
        !e.is_dir && ext.is_some_and(|ext| ext.eq_ignore_ascii_case("svm"))
    };
    let listed = dir.into_iter().flat_map(|d| &d.entries).filter(is_svm);
    let mut entries: Vec<DirEntry> = listed.cloned().collect();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    for entry in entries.iter_mut().filter(|e| e.size == 0) {
        // A damaged File Entry is listed as 0 too.
        entry.size = fs.file_size_at(&mut reader, entry.meta_lba)?;
    }
    let bytes = entries
        .iter()
        .fold(0u64, |sum, e| sum.saturating_add(e.size));
    tracing::info!(
        target: "freemkv::keys",
        phase = "bdplus_files",
        files = entries.len(),
        bytes,
        "a key source asks for the disc's BD+ files (BDSVM/*.svm): reading them"
    );
    if bytes > MAX_BYTES {
        tracing::warn!(target: "freemkv::keys", max_bytes = MAX_BYTES, "the disc's BD+ files are too large to hand over");
        return Err(Error::unread(fs.partition_start()));
    }
    Ok((fs, entries))
}

// All bytes of a file, or an error.
fn read_whole(reader: &mut dyn SectorSource, fs: &UdfFs, entry: &DirEntry) -> Result<Vec<u8>> {
    let mut reader = BufferedSectorReader::new(reader, FS_BATCH_SECTORS);
    Ok(fs.read_entry_limited(&mut reader, entry, Some(entry.size as usize))?)
}

/// A file of an image or a folder, read whole at the first read: one at a time is in memory.
struct InImage {
    image: Arc<(Mutex<Box<dyn SectorSource>>, UdfFs)>,
    entry: DirEntry,
    data: Option<Cursor<Vec<u8>>>,
}

impl Read for InImage {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let data = match &mut self.data {
            Some(data) => data,
            None => {
                let (image, fs) = &*self.image;
                let mut image = image.lock().unwrap_or_else(|e| e.into_inner());
                let data = read_whole(&mut **image, fs, &self.entry)?;
                self.data.insert(Cursor::new(data))
            }
        };
        data.read(buf)
    }
}
