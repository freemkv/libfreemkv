//! AACS Key Database parsing — KEYDB.cfg format.
//!
//! The parser, serialiser and row rules of this crate. It reads what libaacs reads: tags in any
//! case, any blanks or none around `|` and `=`, a key in several parts, a row over several lines.
//! [`crate::KeydbSource`] and its line index run the same row checks as [`KeyDb::parse`], so a
//! change to which rows load belongs here. [`KeyDb::load`] returns a plain
//! [`std::io::Result`], not this crate's error.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Write as _};
use std::fs::File;
use std::io::{self, Read as _};
use std::path::Path;
use std::sync::Arc;

use aacs::hex::{
    parse_hex_bytes, parse_hex_fixed, parse_hex_u8, parse_hex_u16, parse_hex_u32, strip_hex_prefix,
};
use aacs::types::{DeviceKey, HostCert};

/// A keydb per-disc unit key: the CPS-unit number paired with its 16-byte key.
pub type NumberedUnitKey = (u32, [u8; 16]);

/// Upper bound on the keydb.cfg byte size (the public UHD keydb is ~62 MiB;
/// 128 MiB bounds a hostile/corrupt file). The SINGLE definition for the crate:
/// [`KeyDb::load`] uses it as the on-disk load cap and [`crate::KeydbSource`]
/// re-uses it as the decompression-bomb cap on the save/update path, so the two
/// can never drift out of lockstep.
pub(crate) const MAX_KEYDB_BYTES: u64 = 128 * 1024 * 1024;

/// Parsed AACS key database.
///
/// NO `#[derive(Debug)]`: see the hand-written redacting impl below. The
/// derive dumped every processing key and all ~181k discs' key material into
/// any `{:?}`.
pub struct KeyDb {
    /// Device keys for MKB processing
    pub device_keys: Vec<DeviceKey>,
    /// Processing keys (pre-computed media keys for specific MKB versions)
    pub processing_keys: Vec<[u8; 16]>,
    /// Host certificate + private key for SCSI authentication, paired with the
    /// keydb's revocation metadata (the `HostCert` of `aacs` stays pure; the
    /// `Revoked in MKBv<N>` annotation is tracked in this crate).
    pub host_certs: Vec<KeydbHostCert>,
    /// Per-disc VUK entries indexed by disc hash (hex lowercase).
    ///
    /// The key is `Arc<str>` and is the SAME allocation as the entry's own
    /// [`DiscEntry::disc_hash`], so a loaded db holds each hash once, not twice
    /// (~13 MB across the public keydb's 181k entries).
    /// `Arc<str>: Borrow<str>`, so lookups still take a plain `&str`.
    pub disc_entries: HashMap<Arc<str>, DiscEntry>,
}

// Key material must never leak via `{:?}`; both types below carry raw AACS key bytes.

impl fmt::Debug for KeyDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyDb")
            .field("device_keys_len", &self.device_keys.len())
            .field("processing_keys_len", &self.processing_keys.len())
            .field("host_certs_len", &self.host_certs.len())
            .field("disc_entries_len", &self.disc_entries.len())
            .finish()
    }
}

impl fmt::Debug for DiscEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscEntry")
            .field("disc_hash", &self.disc_hash)
            .field("title", &self.title)
            .field("media_key", &self.media_key.map(|_| "<redacted>"))
            .field("vid", &self.vid.map(|_| "<redacted>"))
            .field("vuk", &self.vuk.map(|_| "<redacted>"))
            .field("unit_keys_len", &self.unit_keys.len())
            .field("title_keys_len", &self.title_keys.len())
            .field("mkb_version", &self.mkb_version)
            .field("volume_size", &self.volume_size)
            .field("is_uhd", &self.is_uhd)
            .finish()
    }
}

/// A keydb host certificate together with its revocation generation.
///
/// The [`HostCert`] of `aacs` is intentionally crypto-pure and carries no
/// revocation state; the keydb's `; Revoked in MKBv<N>` comment is parsed
/// here and stored alongside the cert so callers can filter by MKB generation
/// without modifying the library type.
#[derive(Debug, Clone)]
pub struct KeydbHostCert {
    /// The host certificate + private key(s).
    pub cert: HostCert,
    /// The MKB generation at which this host cert was revoked, parsed from a
    /// `; Revoked in MKBv<N>` comment. `None` when the cert carries no such
    /// annotation (treated as never-revoked).
    pub revoked_at_mkb: Option<u32>,
}

/// A per-disc entry from the key database.
///
/// NO `#[derive(Debug)]`: see the hand-written redacting impl above.
#[derive(Clone, Default)]
pub struct DiscEntry {
    /// Disc hash (20 bytes, hex). `Arc<str>` so the entry and the
    /// [`KeyDb::disc_entries`] key that points at it share ONE allocation
    /// instead of two.
    pub disc_hash: Arc<str>,
    /// Disc title
    pub title: String,
    /// Media Key (16 bytes) — from MKB processing
    pub media_key: Option<[u8; 16]>,
    /// Volume ID — the AACS VID (the keydb `I` token), 16 bytes. NOT the disc's
    /// identity (that's `disc_hash`); this is the per-disc Volume ID used to
    /// derive the VUK.
    pub vid: Option<[u8; 16]>,
    /// Volume Unique Key (16 bytes) — decrypts title keys
    pub vuk: Option<[u8; 16]>,
    /// Unit keys (title keys) indexed by CPS unit number
    pub unit_keys: Vec<NumberedUnitKey>,
    /// The title keys of an HD DVD (the keydb `T` token), by their number in its key file.
    /// [`KeyDb::to_keydb_cfg`] does not write them.
    pub title_keys: Vec<NumberedUnitKey>,
    /// MKB version parsed from the trailing `; MKBv<N>` comment, if present.
    pub mkb_version: Option<u32>,
    /// Volume size in bytes parsed from `VolumeSize: <N>` in the comment.
    pub volume_size: Option<u64>,
    /// True if the comment contains the literal `(UHD)` flag.
    pub is_uhd: bool,
}

// What follows `name` in `line`, up to the next `|` or comment.
fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let value = match line.split(name).nth(1) {
        Some(value) => value.split('|').next()?,
        None => line.split('|').find_map(|field| {
            let (start, value) = field.trim_start().split_at_checked(name.len())?;
            start.eq_ignore_ascii_case(name).then_some(value)
        })?,
    };
    Some(uncommented(value))
}

// The digits of `value` in one piece, when they are in several, each with a `0x` or without.
fn in_one_piece(value: &str) -> Option<String> {
    let mut parts = value.split_whitespace().map(strip_hex_prefix);
    let first = parts.next()?;
    Some([first, parts.next()?].into_iter().chain(parts).collect())
}

fn fixed<const N: usize>(value: &str) -> Option<[u8; N]> {
    parse_hex_fixed(value).or_else(|| parse_hex_fixed(&in_one_piece(value)?))
}

// `value` without the `; comment` glued onto it.
fn uncommented(value: &str) -> &str {
    value.split(';').next().unwrap_or_default().trim()
}

// The number right after the first `marker` in `text`, as in `MKBv<N>` and `VolumeSize: <N>`.
fn parse_digits_after<T: std::str::FromStr>(text: &str, marker: &str) -> Option<T> {
    let digits = text.split_once(marker)?.1.trim_ascii_start();
    let end = digits.find(|c: char| !c.is_ascii_digit());
    digits[..end.unwrap_or(digits.len())].parse().ok()
}

// | DK | DEVICE_KEY 0x... | DEVICE_NODE 0x... | KEY_UV 0x... | KEY_U_MASK_SHIFT 0x...
fn parse_device_key(line: &str) -> Option<DeviceKey> {
    Some(DeviceKey {
        key: fixed(field(line, "DEVICE_KEY")?)?,
        node: parse_hex_u16(field(line, "DEVICE_NODE")?)?,
        uv: parse_hex_u32(field(line, "KEY_UV")?)?,
        u_mask_shift: parse_hex_u8(field(line, "KEY_U_MASK_SHIFT")?)?,
    })
}

// An orphan DK row: only `DEVICE_KEY`, treated as terminal by the brute walker. `None` if a
// position field is present: that is a positioned DK (`parse_device_key`).
fn parse_orphan_dk(line: &str) -> Option<[u8; 16]> {
    let position = ["DEVICE_NODE", "KEY_UV", "KEY_U_MASK_SHIFT"];
    if position.iter().any(|name| field(line, name).is_some()) {
        return None;
    }
    fixed(field(line, "DEVICE_KEY")?)
}

// | PK | 0x...
fn parse_processing_key(line: &str) -> Option<[u8; 16]> {
    fixed(uncommented(line.split('|').nth(2)?))
}

// `| HC | HOST_PRIV_KEY 0x... | HOST_CERT 0x... ; Revoked in MKBv<N>`, or `| HC2 |` for AACS 2.0:
// the private key, the certificate and the revocation note. A certificate under `min_cert` bytes
// is dropped here, so that no handshake is tried with it.
fn parse_host_cert<const N: usize>(
    line: &str,
    min_cert: usize,
) -> Option<([u8; N], Vec<u8>, Option<u32>)> {
    let private_key = fixed(field(line, "HOST_PRIV_KEY")?)?;
    let certificate = field(line, "HOST_CERT")?;
    let certificate =
        parse_hex_bytes(certificate).or_else(|| parse_hex_bytes(&in_one_piece(certificate)?))?;
    let revoked_at_mkb = parse_digits_after(line, "Revoked in MKBv");
    (certificate.len() >= min_cert).then_some((private_key, certificate, revoked_at_mkb))
}

// What `KeyDb::parse` threw away, by reason.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ParseStats {
    /// `| DK` rows that parsed as neither a positioned nor an orphan device key.
    pub dk_rejected: usize,
    /// `| PK` rows whose key field did not yield 16 bytes.
    pub pk_rejected: usize,
    /// `| HC` rows rejected (bad hex, short cert, missing field).
    pub hc_rejected: usize,
    /// `| HC2` rows rejected (bad hex, wrong priv length, short cert).
    pub hc2_rejected: usize,
    /// `0x… = …` disc rows the field parser refused outright.
    pub disc_rejected: usize,
    /// Disc rows that loaded with an `M`, `I`, `V` or `U` value that does not parse.
    pub disc_damaged: usize,
    /// Disc rows that REPLACED an earlier row with the same hash (last wins).
    /// Not necessarily corruption, but never something to discover silently:
    /// a duplicated hash means one of the two rows' keys is now unreachable.
    pub disc_duplicate: usize,
}

impl ParseStats {
    /// Total rows the parser refused. Excludes duplicates, which were parsed
    /// successfully and merely overwrote a sibling.
    fn rejected(&self) -> usize {
        self.dk_rejected
            + self.pk_rejected
            + self.hc_rejected
            + self.hc2_rejected
            + self.disc_rejected
            + self.disc_damaged
    }

    // Emit the one summary line, if there is anything to say; returns whether
    // it fired (tests use this). `pub(crate)` so `KeydbSource` can re-emit it
    // on a cache hit too, keeping the warning from going silent forever.
    pub(crate) fn log(&self) -> bool {
        if self.rejected() == 0 && self.disc_duplicate == 0 {
            return false;
        }
        tracing::warn!(
            target: "freemkv::keysource",
            dk_rejected = self.dk_rejected,
            pk_rejected = self.pk_rejected,
            hc_rejected = self.hc_rejected,
            hc2_rejected = self.hc2_rejected,
            disc_rejected = self.disc_rejected,
            disc_damaged = self.disc_damaged,
            disc_duplicate = self.disc_duplicate,
            "keydb.cfg lines were rejected while parsing; the file may be truncated or corrupt (keys past the damage will not resolve)"
        );
        true
    }
}

/// True when `line` is a row `KeyDb::parse` would actually ACCEPT into the db, not merely one
/// carrying the right prefix. `KeydbSource::write`'s "won't persist unparseable content" guard
/// counts entries with THIS, through [`dispatch_line`], so the count cannot drift from the parser.
pub(crate) fn is_parseable_entry_line(line: &str) -> bool {
    let mut keys = GlobalKeys::default();
    match dispatch_line(line, &mut keys, &mut ParseStats::default()) {
        Some(row) => disc_row_hash(row).is_some(),
        None => !keys.is_empty(),
    }
}

/// The keydb's global (non-disc) rows: device keys, processing keys, host certs.
/// A few hundred rows at most, unlike the ~181k disc rows.
#[derive(Default)]
pub(crate) struct GlobalKeys {
    pub device_keys: Vec<DeviceKey>,
    pub processing_keys: Vec<[u8; 16]>,
    pub host_certs: Vec<KeydbHostCert>,
    // An `HC` row was rejected after the last one that loaded: a following `HC2` row
    // belongs to the rejected one.
    hc_broken: bool,
}

impl GlobalKeys {
    pub(crate) fn is_empty(&self) -> bool {
        self.device_keys.is_empty() && self.processing_keys.is_empty() && self.host_certs.is_empty()
    }
}

enum GlobalRow {
    DeviceKey,
    ProcessingKey,
    HostCert2,
    HostCert,
}

// The kind of a `| DK`, `| PK`, `| HC2` or `| HC` row.
fn global_row(line: &str) -> Option<GlobalRow> {
    let tag = line.strip_prefix('|')?.trim_start();
    let kinds = [
        ("DK", GlobalRow::DeviceKey),
        ("PK", GlobalRow::ProcessingKey),
        ("HC2", GlobalRow::HostCert2),
        ("HC", GlobalRow::HostCert),
    ];
    let is = |name: &str| {
        tag.get(..name.len())
            .is_some_and(|t| t.eq_ignore_ascii_case(name))
    };
    kinds
        .into_iter()
        .find_map(|(name, row)| is(name).then_some(row))
}

/// Whether the row that starts with `line` goes on in the next line: a backslash is its last
/// character. A comment ends with its line. A row that was joined goes on by its last character
/// alone: to look at its start again after each line is slow on a file of nothing else.
pub(crate) fn goes_on(line: &str) -> bool {
    line.ends_with('\\') && !line.trim_start().starts_with([';', '#'])
}

/// Adds the line `next` to `row`, which [`goes_on`]. `false` when `next` is a row by itself: a
/// backslash at the end of a title must not cost the disc after it.
pub(crate) fn join(row: &mut String, next: &str) -> bool {
    let line = next.trim();
    if global_row(line).is_some() || disc_row_hash(line).is_some() {
        return false;
    }
    row.pop();
    row.push(' ');
    row.push_str(next);
    true
}

/// The rows of the keydb `data`: its lines, each joined with those in which it goes on.
pub(crate) fn rows(data: &str) -> impl Iterator<Item = Cow<'_, str>> {
    // Strip a leading UTF-8 BOM (U+FEFF): it is NOT trim()-able whitespace, so
    // it would cling to line 1's `0x…` hash and silently drop the first disc
    // row (a keydb saved by a Windows editor).
    let data = data.strip_prefix('\u{feff}').unwrap_or(data);
    let mut lines = data.lines().peekable();
    std::iter::from_fn(move || {
        let line = lines.next()?;
        let mut row = Cow::Borrowed(line);
        if goes_on(line) {
            while row.ends_with('\\')
                && let Some(next) = lines.peek()
                && join(row.to_mut(), next)
            {
                lines.next();
            }
        }
        Some(row)
    })
}

/// One keydb line, as `str::lines` yields it (a leading BOM already stripped):
/// DK/PK/HC/HC2 rows go into `keys` (rejections counted in `stats`), comments
/// and blank lines are skipped, and a `0x`/`0X` row is returned trimmed for the
/// caller's disc-row handling. The ONE dispatch [`KeyDb::parse_counted`] and the
/// keydb index both run, so the two cannot drift.
pub(crate) fn dispatch_line<'a>(
    line: &'a str,
    keys: &mut GlobalKeys,
    stats: &mut ParseStats,
) -> Option<&'a str> {
    let line = line.trim();
    if line.is_empty() || line.starts_with(';') || line.starts_with('#') {
        return None;
    }

    let row = global_row(line);
    // Positioned rows -> `device_keys` (tree walk); orphan rows (no position fields) ->
    // `processing_keys` (brute walker). Per AACS a "PK" IS a DK at terminal position.
    if let Some(GlobalRow::DeviceKey) = row {
        if let Some(dk) = parse_device_key(line) {
            keys.device_keys.push(dk);
        } else if let Some(key) = parse_orphan_dk(line) {
            keys.processing_keys.push(key);
        } else {
            stats.dk_rejected += 1;
        }
        return None;
    }

    if let Some(GlobalRow::ProcessingKey) = row {
        match parse_processing_key(line) {
            Some(pk) => keys.processing_keys.push(pk),
            None => stats.pk_rejected += 1,
        }
        return None;
    }

    // Host Certificate (AACS 2.0). Augments the preceding HC (AACS 1.0) row. With no HC
    // row of its own (first in the file, after another HC2 row or a rejected HC row) it
    // is carried on a HostCert with an empty v1 cert, never written over another's.
    if let Some(GlobalRow::HostCert2) = row {
        let Some((private_key, certificate, revoked_at_mkb)) = parse_host_cert(line, 132) else {
            stats.hc2_rejected += 1;
            return None;
        };
        let own_hc = keys
            .host_certs
            .last_mut()
            .filter(|hc| hc.cert.private_key_v2.is_none() && !keys.hc_broken);
        if let Some(hc) = own_hc {
            hc.cert.private_key_v2 = Some(private_key);
            hc.cert.certificate_v2 = Some(certificate);
            // The note can stand on the HC2 line instead of the HC line.
            hc.revoked_at_mkb = hc.revoked_at_mkb.or(revoked_at_mkb);
        } else {
            keys.host_certs.push(KeydbHostCert {
                cert: HostCert {
                    private_key: [0u8; 20],
                    certificate: Vec::new(),
                    private_key_v2: Some(private_key),
                    certificate_v2: Some(certificate),
                },
                revoked_at_mkb,
            });
        }
        return None;
    }

    // Host Certificate (AACS 1.0), 92 bytes.
    if let Some(GlobalRow::HostCert) = row {
        let parsed = parse_host_cert(line, 92);
        keys.hc_broken = parsed.is_none();
        match parsed {
            Some((private_key, certificate, revoked_at_mkb)) => {
                keys.host_certs.push(KeydbHostCert {
                    cert: HostCert {
                        private_key,
                        certificate,
                        private_key_v2: None,
                        certificate_v2: None,
                    },
                    revoked_at_mkb,
                });
            }
            None => stats.hc_rejected += 1,
        }
        return None;
    }

    // Gate on the `0x` PREFIX alone, not the `=` a disc row also needs: the caller COUNTS a
    // malformed `0x…` row as rejected, never silently dropping it.
    (line.starts_with("0x") || line.starts_with("0X")).then_some(line)
}

// One value of a disc row's `| TAG | value` fields.
enum DiscField {
    MediaKey([u8; 16]),
    Vid([u8; 16]),
    Vuk([u8; 16]),
    UnitKey(u32, [u8; 16]),
    TitleKey(u32, [u8; 16]),
}

// Hands `found` each value in `rest` (a disc row after its `=`), and returns whether that was all
// of it: `| TAG | value` with one blank around each `|`, and no value that does not parse.
// Nearly every row is so. Allocation-free: the keydb index runs it on every row.
fn scan_plain(rest: &str, mut found: impl FnMut(DiscField)) -> bool {
    // The first part is ALWAYS the title, never a tag.
    let Some((title, mut fields)) = rest.split_once('|') else {
        return true;
    };
    if !title.ends_with(' ') {
        return false;
    }
    let (mut tag, mut after_unit_keys) = (b' ', false);
    loop {
        let (part, more) = match fields.split_once('|') {
            Some((part, more)) => (part.strip_suffix(' '), Some(more)),
            None => (Some(fields), None),
        };
        let Some(part) = part.and_then(|part| part.strip_prefix(' ')) else {
            return false;
        };
        let part = part.trim();
        if tag != b' ' {
            let value = uncommented(part);
            if tag == b'U' {
                // Unit keys: "1-0xKEY 2-0xKEY".
                for pair in value.split(' ').filter(|pair| !pair.is_empty()) {
                    let Some((number, key)) = numbered_key(pair) else {
                        return false;
                    };
                    found(DiscField::UnitKey(number, key));
                }
            } else if !value.is_empty() {
                let Some(key) = parse_hex_fixed(value) else {
                    return false;
                };
                found(match tag {
                    b'M' => DiscField::MediaKey(key),
                    b'I' => DiscField::Vid(key),
                    _ => DiscField::Vuk(key),
                });
            }
            (tag, after_unit_keys) = (b' ', tag == b'U');
        } else {
            match part.as_bytes() {
                [letter @ (b'M' | b'I' | b'V' | b'U')] => tag = *letter,
                [b'm' | b'i' | b'v' | b'u' | b'T' | b't'] => return false,
                [_] => {}
                // More unit keys, in a field of their own.
                _ if after_unit_keys => return false,
                _ => {}
            }
            after_unit_keys = false;
        }
        let Some(more) = more else {
            return true;
        };
        fields = more;
    }
}

// `1-0xKEY`
fn numbered_key(pair: &str) -> Option<NumberedUnitKey> {
    let (number, key) = pair.split_once('-')?;
    Some((number.parse().ok()?, parse_hex_fixed(key)?))
}

// As `scan_plain`, for a row in any form, and returns how many values do not parse.
fn scan_free(rest: &str, mut found: impl FnMut(DiscField)) -> usize {
    let fields = rest.split_once('|').map_or("", |(_, fields)| fields);
    let (mut tag, mut value_due, mut damaged) = (b' ', false, 0);
    for part in uncommented(fields).split('|').map(str::trim) {
        if !value_due
            && let [letter] = part.as_bytes()
            && letter.is_ascii_alphabetic()
        {
            tag = letter.to_ascii_uppercase();
            value_due = matches!(tag, b'M' | b'I' | b'V' | b'U' | b'T');
            continue;
        }
        let first = std::mem::take(&mut value_due);
        match tag {
            b'U' => damaged += numbered_keys(part, |n, k| found(DiscField::UnitKey(n, k))),
            b'T' => damaged += numbered_keys(part, |n, k| found(DiscField::TitleKey(n, k))),
            b'M' | b'I' | b'V' if first && !part.is_empty() => match fixed(part) {
                Some(key) => found(match tag {
                    b'M' => DiscField::MediaKey(key),
                    b'I' => DiscField::Vid(key),
                    _ => DiscField::Vuk(key),
                }),
                None => damaged += 1,
            },
            _ => {}
        }
    }
    damaged
}

// The keys of `1-0xKEY 2 - 0xHALF 0xHALF`, and how many do not parse.
fn numbered_keys(value: &str, mut found: impl FnMut(u32, [u8; 16])) -> usize {
    let mut damaged = 0;
    let mut parts = value.split('-').peekable();
    let mut number = parts.next().unwrap_or_default().trim();
    if parts.peek().is_none() {
        return usize::from(!number.is_empty());
    }
    while let Some(part) = parts.next() {
        let part = part.trim();
        // The number of the next key stands before its `-`.
        let (digits, next) = match parts.peek() {
            Some(_) => part.rsplit_once(char::is_whitespace).unwrap_or((part, "")),
            None => (part, ""),
        };
        match (number.parse(), fixed(digits)) {
            (Ok(number), Some(key)) => found(number, key),
            _ => damaged += 1,
        }
        number = next;
    }
    damaged
}

impl DiscEntry {
    fn add(&mut self, field: DiscField) {
        match field {
            DiscField::MediaKey(k) => self.media_key = Some(k),
            DiscField::Vid(k) => self.vid = Some(k),
            DiscField::Vuk(k) => self.vuk = Some(k),
            DiscField::UnitKey(n, k) => self.unit_keys.push((n, k)),
            DiscField::TitleKey(n, k) => self.title_keys.push((n, k)),
        }
    }

    fn has_key(&self) -> bool {
        self.media_key.or(self.vid).or(self.vuk).is_some()
            || !self.unit_keys.is_empty()
            || !self.title_keys.is_empty()
    }
}

// The keys of a disc row in any form, from what follows its `=`. What the spaced form gives
// counts, and the free one adds to it, so a title with a `|` in it takes nothing away.
fn scan_any(rest: &str) -> AnyRow {
    let (mut keys, mut free) = (DiscEntry::default(), DiscEntry::default());
    let damaged = scan_spaced(rest, |field| keys.add(field));
    let free_damaged = scan_free(rest, |field| free.add(field));
    let spaced = damaged > 0 || keys.has_key();
    keys.media_key = keys.media_key.or(free.media_key);
    keys.vid = keys.vid.or(free.vid);
    keys.vuk = keys.vuk.or(free.vuk);
    let known: HashSet<_> = keys.unit_keys.iter().copied().collect();
    let more = free
        .unit_keys
        .into_iter()
        .filter(|key| !known.contains(key));
    keys.unit_keys.extend(more);
    keys.title_keys = free.title_keys;
    AnyRow {
        title_ends_at_bar: !spaced && (keys.has_key() || free_damaged > 0),
        damaged: if spaced {
            damaged.min(free_damaged)
        } else {
            free_damaged
        },
        keys,
    }
}

struct AnyRow {
    keys: DiscEntry,
    damaged: usize,
    // At the first `|`, whatever is around it; else at the first ` | `.
    title_ends_at_bar: bool,
}

// The values of ` | TAG | value` fields in `rest` into `found`, and how many do not parse.
fn scan_spaced(rest: &str, mut found: impl FnMut(DiscField)) -> usize {
    let mut damaged = 0;
    // The first chunk is ALWAYS the title; skipping it stops a title matching a field
    // tag ("M"/"I"/"V"/"U") from being eaten as one and shadowing the real field.
    let mut parts = rest.split(" | ").skip(1);
    while let Some(part) = parts.next() {
        let tag = part.trim();
        if !matches!(tag, "M" | "I" | "V" | "U") {
            continue;
        }
        let Some(value) = parts.next() else {
            break;
        };
        let value = uncommented(value);
        if tag == "U" {
            // Unit keys: "1-0xKEY 2-0xKEY".
            for pair in value.split(' ').map(str::trim) {
                if pair.is_empty() || pair == "|" {
                    continue;
                }
                match numbered_key(pair) {
                    Some((n, k)) => found(DiscField::UnitKey(n, k)),
                    None => damaged += 1,
                }
            }
        } else if !value.is_empty() {
            match parse_hex_fixed(value) {
                Some(k) => found(match tag {
                    "M" => DiscField::MediaKey(k),
                    "I" => DiscField::Vid(k),
                    _ => DiscField::Vuk(k),
                }),
                None => damaged += 1,
            }
        }
    }
    damaged
}

/// Whether an accepted disc row holds a key value that does not parse.
pub(crate) fn disc_row_damaged(line: &str) -> bool {
    line.split_once('=')
        .is_some_and(|(_, rest)| !scan_plain(rest, |_| {}) && scan_any(rest).damaged > 0)
}

/// The trimmed `0x…` hash field of a disc row, exactly when
/// [`KeyDb::parse_disc_entry`] accepts the row: a hash, ` = ` and anything, or a `=` with other
/// blanks around it and a key. The hash keeps its original case; the stored form is its ASCII
/// lowercase.
pub(crate) fn disc_row_hash(line: &str) -> Option<&str> {
    let (hash_part, rest) = line.split_once('=')?;
    // The hash must be `0x` + hex digits and nothing else. Anything looser
    // (whitespace, a stray `=`) would load here but re-parse under a
    // different hash after `to_keydb_cfg`, colliding with another row.
    let hash = hash_part.trim();
    let digits = hash
        .strip_prefix("0x")
        .or_else(|| hash.strip_prefix("0X"))?;
    let spaced = hash_part.ends_with(' ') && rest.starts_with(' ');
    (!digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_hexdigit())
        && (spaced || scan_any(rest).keys.has_key()))
    .then_some(hash)
}

/// A disc hash as a caller may write it (any case, padded, with or without `0x`), in the form
/// the disc rows are stored under.
pub(crate) fn stored_hash(disc_hash: &str) -> String {
    let lower = disc_hash.trim().to_lowercase();
    format!("0x{}", lower.trim_start_matches("0x"))
}

/// Every host cert, best first, with no disc input: certs with no `Revoked in MKBv<N>` note in
/// file order, then revoked ones by latest revocation (a later one is the better bet without
/// knowing the disc's generation). Among equals those that can undo bus encryption come first:
/// a drive that encrypts wants one, and every other drive takes it too.
pub(crate) fn rank_host_certs(certs: &[KeydbHostCert]) -> Vec<HostCert> {
    let mut ranked: Vec<&KeydbHostCert> = certs.iter().collect();
    ranked.sort_by_key(|hc| {
        let r = hc.revoked_at_mkb;
        let flags = hc.cert.certificate.get(1);
        let plain_bus = flags.is_none_or(|flags| flags & 1 == 0);
        (r.is_some(), std::cmp::Reverse(r), plain_bus)
    });
    ranked.into_iter().map(|hc| hc.cert.clone()).collect()
}

/// The over-the-cap load error (the same text from every loader).
pub(crate) fn over_cap_error(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "keydb.cfg exceeds {MAX_KEYDB_BYTES} byte cap: {}",
            path.display()
        ),
    )
}

/// The load error of a file that is not UTF-8 and has no row (the same text from every loader).
pub(crate) fn not_utf8_error(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("keydb.cfg is not valid UTF-8: {}", path.display()),
    )
}

// Bytes as a keydb holds them: `0x` and lower-case digits.
struct Hex<'a>(&'a [u8]);

impl fmt::Display for Hex<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("0x")?;
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl KeyDb {
    /// An empty KeyDb, to fill by hand; [`KeyDb::load`] and [`KeyDb::parse`] give a populated one.
    pub fn empty() -> Self {
        KeyDb {
            device_keys: Vec::new(),
            processing_keys: Vec::new(),
            host_certs: Vec::new(),
            disc_entries: HashMap::new(),
        }
    }

    /// Parse a KEYDB.cfg file from a string.
    ///
    /// Lines the parser cannot use are counted and summarised in ONE
    /// `tracing::warn!` — they are never dropped silently.
    pub fn parse(data: &str) -> Self {
        let (db, stats) = Self::parse_counted(data);
        stats.log();
        db
    }

    // `Self::parse` without the log, and what it counted.
    pub(crate) fn parse_counted(data: &str) -> (Self, ParseStats) {
        let mut stats = ParseStats::default();
        let mut keys = GlobalKeys::default();
        let mut disc_entries: HashMap<Arc<str>, DiscEntry> = HashMap::new();

        // No entry cap — a keydb must hold every row.
        for row in rows(data) {
            let Some(line) = dispatch_line(&row, &mut keys, &mut stats) else {
                continue;
            };
            let Some((entry, damaged)) = Self::disc_entry_counted(line) else {
                stats.disc_rejected += 1;
                continue;
            };
            stats.disc_damaged += usize::from(damaged > 0);
            // The map key IS the entry's own `disc_hash` allocation, not a second copy.
            let replaced = disc_entries.insert(entry.disc_hash.clone(), entry);
            stats.disc_duplicate += usize::from(replaced.is_some());
        }

        let db = KeyDb {
            device_keys: keys.device_keys,
            processing_keys: keys.processing_keys,
            host_certs: keys.host_certs,
            disc_entries,
        };
        (db, stats)
    }

    /// Load a KEYDB.cfg from disk.
    ///
    /// A read failure (missing or unreadable file) surfaces as an [`std::io::Error`]; a file over
    /// the cap, or one that is not UTF-8 and has no row, as [`std::io::ErrorKind::InvalidData`].
    /// A title or comment in another encoding loads with `U+FFFD` in it. A valid file
    /// without keys gives an empty [`KeyDb`], not an error.
    pub fn load(path: &Path) -> io::Result<Self> {
        let (db, stats) = Self::load_counted(File::open(path)?, path)?;
        stats.log();
        Ok(db)
    }

    // `Self::load` from an ALREADY-OPEN file, without the log.
    pub(crate) fn load_counted(f: File, path: &Path) -> io::Result<(Self, ParseStats)> {
        // Read through a hard `take` cap rather than trusting a stat: a `metadata`
        // pre-check reports len 0 for a FIFO/char device (e.g. would read `/dev/zero` forever).
        let mut buf = Vec::new();
        f.take(MAX_KEYDB_BYTES + 1).read_to_end(&mut buf)?;
        if buf.len() as u64 > MAX_KEYDB_BYTES {
            return Err(over_cap_error(path));
        }
        let data = match String::from_utf8(buf) {
            Ok(data) => data,
            Err(e) => {
                let (db, stats) = Self::parse_counted(&String::from_utf8_lossy(e.as_bytes()));
                return if db.is_empty() {
                    Err(not_utf8_error(path))
                } else {
                    Ok((db, stats))
                };
            }
        };
        Ok(Self::parse_counted(&data))
    }

    fn is_empty(&self) -> bool {
        self.disc_entries.is_empty()
            && self.device_keys.is_empty()
            && self.processing_keys.is_empty()
            && self.host_certs.is_empty()
    }

    /// Look up a disc by its hash, in any case, with or without the `0x`.
    pub fn find_disc(&self, disc_hash: &str) -> Option<&DiscEntry> {
        self.disc_entries.get(stored_hash(disc_hash).as_str())
    }

    /// Serialize back to keydb.cfg text — the INVERSE of [`Self::parse`], so the
    /// keydb wire format lives in ONE place (parse + emit together). Emits, in a
    /// deterministic order: host certs, device keys, processing keys, then one
    /// line per disc entry (sorted by hash). `parse(to_keydb_cfg(kd))` reproduces
    /// every field but [`DiscEntry::title_keys`]. Used by the key-import tool to export a complete
    /// keydb.cfg (keys + host certs + VIDs).
    pub fn to_keydb_cfg(&self) -> String {
        let mut out = String::new();
        // Writing to a `String` cannot fail.
        let _ = self.write_cfg(&mut out);
        out
    }

    fn write_cfg(&self, out: &mut String) -> fmt::Result {
        // A cert with only the AACS 2.0 half goes first: behind an `HC` row without one, the
        // parser would give it to that row.
        let (hc2_only, with_hc): (Vec<_>, Vec<_>) = self.host_certs.iter().partition(|hc| {
            hc.cert.certificate.is_empty()
                && hc.cert.private_key_v2.is_some()
                && hc.cert.certificate_v2.is_some()
        });
        let hc2_only = hc2_only.into_iter().map(|hc| (hc, false));
        for (hc, has_hc_row) in hc2_only.chain(with_hc.into_iter().map(|hc| (hc, true))) {
            let cert = &hc.cert;
            let mut revoked = hc
                .revoked_at_mkb
                .map(|n| format!(" ; Revoked in MKBv{n}"))
                .unwrap_or_default();
            if has_hc_row {
                let (key, cert) = (Hex(&cert.private_key), Hex(&cert.certificate));
                writeln!(
                    out,
                    "| HC | HOST_PRIV_KEY {key} | HOST_CERT {cert}{revoked}"
                )?;
                revoked.clear();
            }
            if let (Some(key), Some(cert)) = (&cert.private_key_v2, &cert.certificate_v2) {
                let (key, cert) = (Hex(key), Hex(cert));
                writeln!(
                    out,
                    "| HC2 | HOST_PRIV_KEY {key} | HOST_CERT {cert}{revoked}"
                )?;
            }
        }

        for dk in &self.device_keys {
            writeln!(
                out,
                "| DK | DEVICE_KEY {} | DEVICE_NODE 0x{:04x} | KEY_UV 0x{:08x} | KEY_U_MASK_SHIFT 0x{:02x}",
                Hex(&dk.key),
                dk.node,
                dk.uv,
                dk.u_mask_shift
            )?;
        }
        for pk in &self.processing_keys {
            writeln!(out, "| PK | {}", Hex(pk))?;
        }

        // Sorted by hash for a deterministic, diff-friendly file.
        let mut discs: Vec<_> = self.disc_entries.iter().collect();
        discs.sort_unstable_by_key(|(hash, _)| *hash);
        for (hash, d) in discs {
            // The stored hash carries its `0x`, and the title is kept as it was read.
            let title = if d.title.is_empty() {
                "Unknown"
            } else {
                &d.title
            };
            write!(out, "{hash} = {title}")?;
            for (tag, key) in [("M", d.media_key), ("I", d.vid), ("V", d.vuk)] {
                if let Some(key) = key {
                    write!(out, " | {tag} | {}", Hex(&key))?;
                }
            }
            if !d.unit_keys.is_empty() {
                out.push_str(" | U |");
                for (n, k) in &d.unit_keys {
                    write!(out, " {n}-{}", Hex(k))?;
                }
            }
            // After the last field, whichever it is: every value is cut at the `;`.
            if d.mkb_version.is_some() || d.volume_size.is_some() || d.is_uhd {
                out.push_str(" ;");
                if let Some(v) = d.mkb_version {
                    write!(out, " MKBv{v}")?;
                }
                if let Some(size) = d.volume_size {
                    write!(out, " VolumeSize: {size}")?;
                }
                if d.is_uhd {
                    out.push_str(" (UHD)");
                }
            }
            out.push('\n');
        }
        Ok(())
    }

    // 0x<hash> = <title> | D | <date> | M | 0x<mk> | I | 0x<id> | V | 0x<vuk> | U | <unit_keys> ; <comment>
    pub(crate) fn parse_disc_entry(line: &str) -> Option<DiscEntry> {
        Self::disc_entry_counted(line).map(|(entry, _)| entry)
    }

    // The same, and how many of its values do not parse.
    fn disc_entry_counted(line: &str) -> Option<(DiscEntry, usize)> {
        let (_, rest) = line.split_once('=')?;
        // `disc_row_hash` is the whole accept/reject decision: the rest cannot fail.
        let mut entry = DiscEntry {
            disc_hash: Arc::from(disc_row_hash(line)?.to_ascii_lowercase()),
            title: String::new(),
            media_key: None,
            vid: None,
            vuk: None,
            unit_keys: Vec::new(),
            title_keys: Vec::new(),
            mkb_version: None,
            volume_size: None,
            is_uhd: false,
        };
        let (mut damaged, mut title_ends_at_bar) = (0, true);
        if !scan_plain(rest, |field| entry.add(field)) {
            let row = scan_any(rest);
            (damaged, title_ends_at_bar) = (row.damaged, row.title_ends_at_bar);
            entry = DiscEntry {
                disc_hash: entry.disc_hash,
                ..row.keys
            };
        }

        // Title kept VERBATIM (trimmed), a faithful copy for exact round-trip. The `;`
        // comment follows the last key field; only a title-only row carries it in the
        // title's own chunk, so a `;` in any other title belongs to the title.
        let fields = if title_ends_at_bar {
            rest.split_once('|')
        } else {
            rest.split_once(" | ")
        };
        let (title, comment) = match fields {
            Some((title, fields)) => (title, fields.split_once(';').map_or("", |(_, c)| c)),
            None => rest.split_once(';').unwrap_or((rest, "")),
        };
        entry.title = title.trim().to_string();
        // e.g. "; MKBv76/BEE/FindVUK 1.74 - VolumeSize: 81309007872 (UHD)"
        entry.mkb_version = parse_digits_after(comment, "MKBv");
        entry.volume_size = parse_digits_after(comment, "VolumeSize:");
        entry.is_uhd = comment.contains("(UHD)");
        Some((entry, damaged))
    }
}

#[cfg(test)]
#[path = "keydb_format_tests.rs"]
mod tests;
