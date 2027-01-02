//! A low-RAM index over a `keydb.cfg` file, for [`crate::KeydbSource`].
//!
//! [`KeyDb::parse`] builds a map of every disc row (~181k entries, ~60-70 MB resident). A
//! lookup needs ONE row, so this index keeps only what every lookup needs: the global rows
//! (device keys, processing keys, host certs; a few hundred), and per disc row its binary hash
//! plus the byte offset of its line. A lookup binary-searches the hash, then reads and parses
//! that one line with [`KeyDb::parse_disc_entry`]. ~24 B per row, ~4.3 MB for the real keydb.
//!
//! Parity with [`KeyDb`] is the contract: the same lines are accepted and rejected (one shared
//! dispatch, [`dispatch_line`], and one shared hash check, [`disc_row_hash`]), a duplicated
//! hash resolves to its LAST row, the parse statistics match, and queries are normalised
//! exactly like [`KeyDb::find_disc`].

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use crate::exact_hex;
use crate::keydb_format::{
    DiscEntry, GlobalKeys, KeyDb, MAX_KEYDB_BYTES, ParseStats, disc_row_damaged, disc_row_hash,
    dispatch_line, goes_on, join, not_utf8_error, over_cap_error, stored_hash,
};

// Line offsets are stored as `u32`: every offset is below the load cap.
const _: () = assert!(MAX_KEYDB_BYTES < u32::MAX as u64);

/// The parsed global rows plus a hash -> line-offset index of the disc rows.
#[derive(Default)]
pub(crate) struct KeydbIndex {
    /// Device keys, processing keys and host certs, parsed exactly as [`KeyDb`] parses them.
    pub(crate) keys: GlobalKeys,
    /// One `(binary hash, line offset)` per distinct 40-digit hash, sorted by hash. A hash
    /// on several rows keeps its LAST row, as `KeyDb`'s map insert does.
    rows: Vec<([u8; 20], u32)>,
    /// Valid disc rows whose hash is not exactly 40 hex digits (the parser accepts any
    /// non-empty digit count), keyed by the stored lowercase `0x…` form. Normally empty.
    odd_rows: HashMap<Box<str>, u32>,
    /// The parse statistics `KeyDb::parse_counted` reports for the same text.
    pub(crate) stats: ParseStats,
}

/// What a lookup found.
pub(crate) enum Lookup {
    /// The disc's row.
    Found(DiscEntry),
    /// No row for the hash.
    Missing,
    /// The indexed line no longer holds that hash: the file changed after indexing.
    Stale,
}

/// One raw line as `str::lines` yields it: without its `\n` / `\r\n` ending, and on the
/// file's first line without a UTF-8 BOM (which `KeyDb::parse_counted` strips from the
/// whole text, i.e. from line 1 only).
fn line_text(raw: &str, first_line: bool) -> &str {
    let line = raw.strip_suffix('\n').unwrap_or(raw);
    let line = line.strip_suffix('\r').unwrap_or(line);
    if first_line {
        line.strip_prefix('\u{feff}').unwrap_or(line)
    } else {
        line
    }
}

/// `raw` as `String::from_utf8_lossy` has it, and the quick way for UTF-8.
fn text(raw: &[u8]) -> Cow<'_, str> {
    std::str::from_utf8(raw).map_or_else(|_| String::from_utf8_lossy(raw), Cow::Borrowed)
}

impl KeydbIndex {
    /// Index the keydb read from `file` (from its current position, normally the start).
    pub(crate) fn build(file: &File, path: &Path) -> std::io::Result<Self> {
        Self::read(file, path, |_, _| {})
    }

    /// Index the keydb that `input` gives, which need not be a file. `each` gets every accepted disc
    /// row, after its hash as it stands there.
    ///
    /// Errors match [`KeyDb::load`] for the same bytes: the read is capped at
    /// [`MAX_KEYDB_BYTES`] (over the cap -> `InvalidData`, checked first), and a file that is not
    /// UTF-8 and has no row -> `InvalidData`. The file is streamed line by line; reading each
    /// line's UTF-8 is the same as reading the whole file's, since `\n` never occurs inside a
    /// multi-byte sequence.
    pub(crate) fn read(
        input: impl Read,
        path: &Path,
        mut each: impl FnMut(&str, &str),
    ) -> std::io::Result<Self> {
        let mut reader = BufReader::with_capacity(256 * 1024, input.take(MAX_KEYDB_BYTES + 1));
        let mut keys = GlobalKeys::default();
        let mut stats = ParseStats::default();
        let mut rows: Vec<([u8; 20], u32)> = Vec::new();
        let mut odd_rows: HashMap<Box<str>, u32> = HashMap::new();
        let mut buf = Vec::new();
        let mut offset: u64 = 0;
        let mut utf8_ok = true;
        let mut take = |line: &str, start: u64| {
            let Some(line) = dispatch_line(line, &mut keys, &mut stats) else {
                return;
            };
            let Some(hash) = disc_row_hash(line) else {
                stats.disc_rejected += 1;
                return;
            };
            each(hash, line);
            stats.disc_damaged += usize::from(disc_row_damaged(line));
            // `start` is below the cap (asserted above), so it fits in a u32.
            let at = start as u32;
            // `disc_row_hash` guarantees `0x`/`0X` + ASCII hex digits.
            match exact_hex(&hash[2..]) {
                Some(h) => rows.push((h, at)),
                None => {
                    let hash = hash.to_ascii_lowercase().into_boxed_str();
                    stats.disc_duplicate += usize::from(odd_rows.insert(hash, at).is_some());
                }
            }
        };
        // A row that goes on in the next line, and where it starts.
        let mut open: Option<(String, u64)> = None;
        loop {
            buf.clear();
            let n = reader.read_until(b'\n', &mut buf)?;
            if n == 0 {
                break;
            }
            let start = offset;
            offset += n as u64;
            // Past the cap nothing counts but that.
            if offset > MAX_KEYDB_BYTES {
                continue;
            }
            let raw = text(&buf);
            utf8_ok &= matches!(raw, Cow::Borrowed(_));
            let line = line_text(&raw, start == 0);
            if let Some((mut row, at)) = open.take() {
                let joined = join(&mut row, line);
                if joined && row.ends_with('\\') {
                    open = Some((row, at));
                    continue;
                }
                take(&row, at);
                if joined {
                    continue;
                }
            }
            if goes_on(line) {
                open = Some((line.to_string(), start));
            } else {
                take(line, start);
            }
        }
        if let Some((row, at)) = open {
            take(&row, at);
        }
        if offset > MAX_KEYDB_BYTES {
            return Err(over_cap_error(path));
        }
        if !utf8_ok && keys.is_empty() && rows.is_empty() && odd_rows.is_empty() {
            return Err(not_utf8_error(path));
        }

        // Sort by (hash, offset), then keep each hash's LAST row: the retained element
        // takes the offset of every later duplicate folded into it.
        rows.sort_unstable();
        let before = rows.len();
        rows.dedup_by(|later, kept| {
            let same = later.0 == kept.0;
            if same {
                kept.1 = later.1;
            }
            same
        });
        stats.disc_duplicate += before - rows.len();
        rows.shrink_to_fit();
        odd_rows.shrink_to_fit();

        Ok(Self {
            keys,
            rows,
            odd_rows,
            stats,
        })
    }

    /// Distinct disc entries: `KeyDb::disc_entries.len()` for the same text.
    pub(crate) fn entries(&self) -> usize {
        self.rows.len() + self.odd_rows.len()
    }

    /// Look `query` up as [`KeyDb::find_disc`] does, reading its one row from `file`: the handle
    /// whose stamp matched this index. A row that no longer parses to the queried hash reports
    /// [`Lookup::Stale`].
    pub(crate) fn find(&self, file: &File, query: &str) -> std::io::Result<Lookup> {
        let hash = stored_hash(query);
        let offset = match exact_hex(&hash[2..]) {
            Some(h) => {
                let at = self.rows.binary_search_by_key(&h, |row| row.0);
                at.ok().map(|i| self.rows[i].1)
            }
            None => self.odd_rows.get(hash.as_str()).copied(),
        };
        let Some(offset) = offset else {
            return Ok(Lookup::Missing);
        };
        Ok(match read_entry(file, offset)? {
            Some(entry) if *entry.disc_hash == *hash => Lookup::Found(entry),
            _ => Lookup::Stale,
        })
    }
}

/// Read and parse the one disc row that starts at `offset`. `None` when there is no disc row: the
/// file changed after it was indexed.
fn read_entry(file: &File, offset: u32) -> std::io::Result<Option<DiscEntry>> {
    let mut handle = file;
    handle.seek(SeekFrom::Start(u64::from(offset)))?;
    let mut reader = BufReader::new(Read::take(handle, MAX_KEYDB_BYTES + 1));
    let mut buf = Vec::new();
    reader.read_until(b'\n', &mut buf)?;
    let mut row = line_text(&text(&buf), offset == 0).to_string();
    while row.ends_with('\\') {
        buf.clear();
        if reader.read_until(b'\n', &mut buf)? == 0
            || !join(&mut row, line_text(&text(&buf), false))
        {
            break;
        }
    }
    Ok(KeyDb::parse_disc_entry(row.trim()))
}

#[cfg(test)]
#[path = "keydb_index_tests.rs"]
mod tests;
