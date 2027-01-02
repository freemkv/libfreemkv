//! Which copy of an AACS file is read. A disc has most of them twice, and an image holds a sector
//! that it lost as zeros.

use crate::{SECTOR_BYTES, mkb};
use std::fmt::Display;

/// Why a file was not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unread<E> {
    /// It is not there.
    Missing,
    /// A part of it does not read. Its copy is somewhere else.
    Sector(E),
    /// The read failed for another reason, which its copy may have as well.
    Source(E),
    /// Nothing about the copies: there is no point in reading them, unless a damaged one was read.
    Other(E),
    /// Reading is over.
    Ended(E),
}

/// Reads the first of `paths` that is there and whole, with `read`.
///
/// One that starts with a blank sector gives way to any other file of `paths`, one that lost a
/// later sector only to a whole copy of the same file. When there is no whole one, the damaged one
/// is returned, and `Err` has the error that says most, or `None` when no file is there.
pub fn read_first<P: AsRef<str>, E: Display>(
    paths: &[P],
    read: impl FnMut(&str) -> Result<Vec<u8>, Unread<E>>,
) -> Result<Vec<u8>, Option<E>> {
    let damaged = |path: &str, file: &[u8]| lost_inside(file) || key_block_lost(path, file);
    first_whole(paths, damaged, read)
}

/// Reads the records of the first Media Key Block of `paths` that is whole, as [`read_first`] does,
/// without the zeros behind them, which can be 120 MB. `read` gets how many bytes are wanted from
/// the start of the file, and returns fewer only when it ends before.
pub fn read_mkb<P: AsRef<str>, E: Display>(
    paths: &[P],
    mut read: impl FnMut(&str, usize) -> Result<Vec<u8>, Unread<E>>,
) -> Result<Vec<u8>, Option<E>> {
    let mut want = MKB_START;
    loop {
        // The file ended inside of a record.
        let cut = |file: &[u8]| {
            file.len() < want
                && mkb::mkb_prefix_end(file).is_err()
                && mkb::mkb_content_len(file) < file.len()
        };
        let damaged = |_: &str, file: &[u8]| lost_inside(file) || cut(file);
        let file = first_whole(paths, damaged, |path| read(path, want))?;
        match mkb::mkb_prefix_end(&file) {
            Err(need) if file.len() >= want && want < MKB_MOST => {
                want = (want * 2).max(need).min(MKB_MOST);
            }
            _ => return Ok(mkb::trim_mkb(file)),
        }
    }
}

// The records of a real MKB, about 4 MB on a UHD, fit in the first read.
const MKB_START: usize = 4 << 20;
const MKB_MOST: usize = 64 << 20;

fn first_whole<P: AsRef<str>, E: Display>(
    paths: &[P],
    damaged: impl Fn(&str, &[u8]) -> bool,
    mut read: impl FnMut(&str) -> Result<Vec<u8>, Unread<E>>,
) -> Result<Vec<u8>, Option<E>> {
    let mut blank = None;
    let mut holed: Option<(&str, Vec<u8>)> = None;
    // The first path that did not read or was blank, and the two kinds of errors.
    let (mut failed, mut sector, mut source) = (None, None, None);
    for path in paths {
        let path: &str = path.as_ref();
        if holed.as_ref().is_some_and(|held| !same_file(held.0, path)) {
            continue;
        }
        let in_hand = blank.is_some() || holed.is_some();
        let (error, kept) = match read(path) {
            Ok(file) if starts_blank(&file) => {
                tracing::warn!(target: "aacs", path, "AACS file starts blank; trying its next copy");
                blank.get_or_insert(file);
                failed.get_or_insert(path);
                continue;
            }
            Ok(file) if damaged(path, &file) => {
                tracing::warn!(target: "aacs", path, "a part of an AACS file is lost; a whole copy is preferred");
                holed.get_or_insert((path, file));
                continue;
            }
            Ok(file) => {
                note_replaced(failed, path);
                return Ok(file);
            }
            Err(Unread::Ended(e)) => return Err(Some(e)),
            Err(Unread::Other(e)) if !in_hand => return Err(Some(e)),
            Err(Unread::Source(e)) => (e, &mut source),
            Err(Unread::Sector(e)) if !in_hand => (e, &mut sector),
            // A damaged copy is better than this.
            Err(_) => continue,
        };
        tracing::warn!(target: "aacs", path, %error, "an AACS file cannot be read; trying the next one");
        failed.get_or_insert(path);
        *kept = Some(error);
    }
    if let Some((path, file)) = holed {
        note_replaced(failed, path);
        return Ok(file);
    }
    match (source, blank) {
        (None, Some(file)) => Ok(file),
        (source, _) => Err(source.or(sector)),
    }
}

// Says that `used` stands in for `failed`, a different file.
fn note_replaced(failed: Option<&str>, used: &str) {
    if let Some(lost) = failed.filter(|path| !same_file(path, used)) {
        tracing::warn!(target: "aacs", lost, used, "an AACS file is lost; a different one is used in its place and may not fit this disc's titles");
    }
}

fn name_of(path: &str) -> String {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.to_ascii_lowercase()
}

// Whether two paths are copies of one file. Some copy programs rename an `.inf` to `.bak`.
fn same_file(a: &str, b: &str) -> bool {
    let name = |path| {
        let name = name_of(path);
        let renamed = name.strip_suffix(".bak").map(|stem| format!("{stem}.inf"));
        renamed.unwrap_or(name)
    };
    name(a) == name(b)
}

/// Whether the first sector of `file` is all zeros, as an image holds a lost one. No AACS file starts
/// with 2048 of them.
pub fn starts_blank(file: &[u8]) -> bool {
    is_blank(&file[..file.len().min(SECTOR_BYTES)])
}

fn is_blank(sector: &[u8]) -> bool {
    sector.iter().all(|&b| b == 0)
}

// Whether a blank sector lies ahead of other data. Zeros at the end are padding.
fn lost_inside(file: &[u8]) -> bool {
    let mut sectors = file.chunks(SECTOR_BYTES).map(is_blank);
    sectors.any(|blank| blank) && sectors.any(|blank| !blank)
}

fn key_block_lost(path: &str, file: &[u8]) -> bool {
    name_of(path).starts_with("unit_key_ro.") && key_block_blank(file)
}

/// Whether a Unit Key file lost a sector that its keys lie in, also at its end.
///
/// The key block starts at the offset in the first four bytes, and its own first two count the
/// units. The keys lie 48 bytes apart from its byte 48 on, and further apart in AACS 2.
pub fn key_block_blank(file: &[u8]) -> bool {
    let Some(&start) = file.first_chunk() else {
        return false;
    };
    let start = u32::from_be_bytes(start) as usize;
    let Some(&units) = file.get(start..).and_then(|block| block.first_chunk()) else {
        return false;
    };
    let units = usize::from(u16::from_be_bytes(units));
    // Blank, the first sector says nothing about the number of keys.
    let end = start + units * 48 + 16;
    let sectors = file.chunks(SECTOR_BYTES).take(end.div_ceil(SECTOR_BYTES));
    sectors.skip(start / SECTOR_BYTES).any(is_blank)
}

#[cfg(test)]
#[path = "files_tests.rs"]
mod tests;
