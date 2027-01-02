//! AACS on a disc: where its files lie, the unit checks by container and the resolution trace.
//! Parsing, key derivation and the ciphers are the `aacs` crate's, re-exported here by name.
//! Keys are acquired only through [`crate::keys::KeyRing::acquire`]; title keys decrypt
//! m2ts stream content (AES-128-CBC).

pub mod content;
pub mod segment;
pub mod trace;
pub mod types;

// These hold nothing that decrypts content, so they are public as they are.
#[doc(hidden)]
pub use ::aacs::segment_key;
pub use ::aacs::{cci, inf, mkb, variant};

// HD DVD per-pack content encryption (`[HD]` §4.3).
pub(crate) use ::aacs::hddvd;
#[cfg(test)]
pub(crate) use ::aacs::test_util;

/// Key derivation: device, processing, media and volume keys down to the unit keys.
pub mod derive {
    pub use ::aacs::derive::{
        KeyCandidate, MkbClassError, ResolvedChain, check_mkb_class, decrypt_unit_key,
        derive_media_key_and_pk_from_dk, derive_media_key_from_dk, derive_media_key_from_pk,
        derive_vuk, probe, resolve_candidate,
    };

    /// [`recover_dk_position`](::aacs::derive::recover_dk_position) on all cores, at most eight.
    pub fn recover_dk_position(mkb: &[u8], key: &[u8; 16]) -> Option<super::DeviceKey> {
        let threads = std::thread::available_parallelism().map_or(2, |n| n.get().min(8));
        ::aacs::derive::recover_dk_position(mkb, key, threads)
    }
}

/// The stable error code (the `E71xx` family) of a failed variant derivation.
pub fn variant_error_code(e: variant::MediaKeyVariantError) -> u16 {
    use crate::error::*;
    use variant::MediaKeyVariantError as V;
    match e {
        V::NotVariantMkb => E_MKB_VARIANT_NOT_VARIANT,
        V::MkbIncomplete => E_MKB_VARIANT_INCOMPLETE,
        V::ProcessingKeyUnavailable => E_MKB_VARIANT_PK_UNAVAILABLE,
        V::SoftCorrectionRequired => E_MKB_VARIANT_SOFT_CORRECTION,
        V::OnlineChallengeRequired => E_MKB_VARIANT_ONLINE_CHALLENGE,
        V::VariantsTableUnavailable => E_MKB_VARIANT_TABLE_UNAVAILABLE,
        V::VkdIndexOutOfRange => E_MKB_VARIANT_VKD_RANGE,
        V::MediaKeyVerifyFailed => E_MKB_VARIANT_VERIFY_FAILED,
    }
}

/// The stable error code of an MKB whose class has no supported derivation.
pub fn mkb_class_error_code(e: derive::MkbClassError) -> u16 {
    match e {
        derive::MkbClassError::Unsupported(_) => crate::error::E_MKB_CLASS_UNSUPPORTED,
    }
}

// On-disc UDF paths to the AACS key-input files; each AacsRole resolves to an ordered
// candidate list walked by read_first (see role_paths, find_hddvd_aacs_dir).
/// Primary Unit Key file path.
pub const PATH_UNIT_KEY_RO: &str = "/AACS/Unit_Key_RO.inf";
pub const PATH_UNIT_KEY_RO_DECRYPTED: &str = "/AACS/Unit_Key_RO.bak";
pub const PATH_UNIT_KEY_RO_DUPLICATE: &str = "/AACS/DUPLICATE/Unit_Key_RO.inf";
pub const PATH_MKB_RO: &str = "/AACS/MKB_RO.inf";
pub const PATH_MKB_RO_DUPLICATE: &str = "/AACS/DUPLICATE/MKB_RO.inf";
pub const PATH_CONTENT_CERT: &str = "/AACS/Content000.cer";
pub const PATH_CONTENT_CERT_ALT: &str = "/AACS/Content001.cer";
const PATH_CONTENT_CERT_DUPLICATE: &str = "/AACS/DUPLICATE/Content000.cer";
const PATH_CONTENT_CERT_ALT_DUPLICATE: &str = "/AACS/DUPLICATE/Content001.cer";
// A Title Key File is a fixed 2480 bytes (AACS HD DVD Book, Table 3-8): one past this is none.
const MAX_TITLE_KEY_FILE: u64 = 16 * 1024;

/// An AACS key-input role. `role_paths` maps it to an ordered candidate path
/// list (BD/UHD constants, then the discovered HD DVD files).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AacsRole {
    /// Title-key file: BD/UHD `Unit_Key_RO.inf`, HD DVD `VTKF*.AACS`
    /// (magic `DVD_HD_V_TKF`). The disc_hash is `SHA1` of this file.
    UnitKey,
    /// Media Key Block: BD/UHD `MKB_RO.inf` (then its DUPLICATE copy), HD DVD `MKBROM.AACS`.
    Mkb,
    /// Content certificate: BD/UHD `Content000/001.cer` (then their DUPLICATE copies), HD DVD
    /// `CONTENT_CERT.AACS` (byte 0 gives the AACS major).
    ContentCert,
}

// The HD DVD AACS directory in a parsed UDF tree, if present: any root directory holding
// MKBROM.AACS, whatever its name (`ANY!`, `AAC!`, plain `AACS` on "300"). A `*_BAK` mirror is the
// directory only when no primary exists; `role_paths` lists its copies after the primary's.
pub(crate) fn find_hddvd_aacs_dir(udf: &crate::udf::UdfFs) -> Option<&crate::udf::DirEntry> {
    let mut dirs = udf.root.entries.iter().filter(|e| {
        e.is_dir
            && e.entries
                .iter()
                .any(|c| !c.is_dir && c.name.eq_ignore_ascii_case("MKBROM.AACS"))
    });
    let is_bak = |e: &crate::udf::DirEntry| e.name.to_ascii_uppercase().ends_with("_BAK");
    let first = dirs.next()?;
    if !is_bak(first) {
        return Some(first);
    }
    dirs.find(|e| !is_bak(e)).or(Some(first))
}

// An AACS key role's candidate paths, in order: the fixed BD/UHD `/AACS/…`, then the HD DVD files,
// each before its `*_BAK` copy. UnitKey takes each VTKF*.AACS up to `MAX_TITLE_KEY_FILE` bytes,
// once per name: the file of the playlist in use, then the rest by name.
pub(crate) fn role_paths(udf: &crate::udf::UdfFs, role: AacsRole) -> Vec<String> {
    let mut v: Vec<String> = match role {
        AacsRole::UnitKey => vec![
            PATH_UNIT_KEY_RO,
            PATH_UNIT_KEY_RO_DECRYPTED,
            PATH_UNIT_KEY_RO_DUPLICATE,
        ],
        AacsRole::Mkb => vec![PATH_MKB_RO, PATH_MKB_RO_DUPLICATE],
        AacsRole::ContentCert => vec![
            PATH_CONTENT_CERT,
            PATH_CONTENT_CERT_ALT,
            PATH_CONTENT_CERT_DUPLICATE,
            PATH_CONTENT_CERT_ALT_DUPLICATE,
        ],
    }
    .into_iter()
    .map(String::from)
    .collect();

    if let Some(dir) = find_hddvd_aacs_dir(udf) {
        let d = &dir.name;
        // Its `*_BAK` mirror: each copy is tried after the file it copies.
        let bak = format!("{d}_BAK");
        let mirror = udf
            .root
            .entries
            .iter()
            .find(|e| e.is_dir && e.name.eq_ignore_ascii_case(&bak));
        match role {
            AacsRole::Mkb => {
                v.push(format!("/{d}/MKBROM.AACS"));
                v.extend(mirror.map(|m| format!("/{}/MKBROM.AACS", m.name)));
            }
            AacsRole::ContentCert => {
                v.push(format!("/{d}/CONTENT_CERT.AACS"));
                v.extend(mirror.map(|m| format!("/{}/CONTENT_CERT.AACS", m.name)));
            }
            AacsRole::UnitKey => {
                // Glob VTKF*.AACS (Freedom ships VTKF090 + VTKF100). Callers use the first that
                // reads, so the order decides the title keys and the disc hash. A path opens the
                // first file of its name in any case: only that one counts.
                let listed = udf.find_dir(&format!("/{d}")).unwrap_or(dir);
                let mut seen = std::collections::HashSet::new();
                let (usable, oversized): (Vec<_>, Vec<_>) = listed
                    .entries
                    .iter()
                    .filter(|e| !e.is_dir)
                    .filter(|e| {
                        let u = e.name.to_ascii_uppercase();
                        u.starts_with("VTKF") && u.ends_with(".AACS")
                    })
                    .filter(|e| seen.insert(e.name.to_ascii_uppercase()))
                    .partition(|e| e.size <= MAX_TITLE_KEY_FILE);
                // One line, however many a crafted folder lists.
                if let Some(e) = oversized.first() {
                    tracing::warn!(target: "freemkv::disc", file = %e.name, size = e.size, "title key file is far too large; not used");
                }
                let mut names: Vec<&str> = usable.into_iter().map(|e| e.name.as_str()).collect();
                names.sort_unstable();
                // `[HD]` §3.4: "VPLST%%%.XPL" shall be accompanied by "VTKF%%%.AACS", and no two
                // playlists share one: the file of the playlist the titles come from is first.
                let playlist =
                    titles::hddvd_playlist_name(udf).and_then(|n| name_number(n, "VPLST", ".XPL"));
                if let Some(number) = playlist {
                    names.sort_by_key(|n| name_number(n, "VTKF", ".AACS") != Some(number));
                }
                // As a path opens it: the first file of a name, in any case.
                let mut copies = std::collections::HashMap::new();
                for e in mirror.iter().flat_map(|m| &m.entries).filter(|e| !e.is_dir) {
                    copies.entry(e.name.to_ascii_uppercase()).or_insert(e.size);
                }
                for n in names {
                    v.push(format!("/{d}/{n}"));
                    let copy = copies.get(&n.to_ascii_uppercase());
                    if let Some(m) =
                        mirror.filter(|_| copy.is_some_and(|&s| s <= MAX_TITLE_KEY_FILE))
                    {
                        v.push(format!("/{}/{n}", m.name));
                    }
                }
            }
        }
    }
    v
}

// The `%%%` of a `VPLST%%%.XPL` or `VTKF%%%.AACS` name; `None` when it has none.
fn name_number<'a>(name: &'a str, prefix: &str, ext: &str) -> Option<&'a str> {
    let end = name.len().checked_sub(ext.len())?;
    name.get(prefix.len()..end).filter(|n| !n.is_empty())
}

// An image holds a lost sector as zeros, and no AACS file starts with 2048 of them.
pub(crate) fn starts_blank(file: &[u8]) -> bool {
    file.iter()
        .take(crate::consts::SECTOR_BYTES)
        .all(|&b| b == 0)
}

// Whether an all-zero sector lies ahead of other data, as one an image lost does. Zeros at the
// end are padding.
fn lost_inside(file: &[u8]) -> bool {
    let mut zero = false;
    for sector in file.chunks(crate::consts::SECTOR_BYTES) {
        if sector.iter().any(|&b| b != 0) {
            if zero {
                return true;
            }
        } else {
            zero = true;
        }
    }
    false
}

// [`key_block_blank`] of a Unit Key file; other files have no such block.
fn key_block_lost(path: &str, file: &[u8]) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    name.starts_with("unit_key_ro.") && key_block_blank(file)
}

// Whether a Unit Key file lost a sector its keys lie in. KS-12: the block starts at the offset
// in bytes 0..4; KS-14: its first two bytes count the units. Keys lie at +48, 48 bytes apart
// (more in AACS 2, where a shorter end is assumed).
pub(crate) fn key_block_blank(file: &[u8]) -> bool {
    const SECTOR: usize = crate::consts::SECTOR_BYTES;
    let Some(&[a, b, c, d]) = file.first_chunk::<4>() else {
        return false;
    };
    let start = u32::from_be_bytes([a, b, c, d]) as usize;
    let blank = |i: usize| {
        file.chunks(SECTOR)
            .nth(i)
            .is_some_and(|s| s.iter().all(|&b| b == 0))
    };
    let Some(&[hi, lo]) = file.get(start..).and_then(|f| f.first_chunk::<2>()) else {
        return false;
    };
    if blank(start / SECTOR) {
        return true;
    }
    let units = usize::from(u16::from_be_bytes([hi, lo]));
    let Some(last) = units.checked_sub(1).map(|n| start + 48 + 48 * n + 15) else {
        return false;
    };
    (start / SECTOR..=last / SECTOR).any(blank)
}

// Whether two candidate paths are copies of one file; `.bak` is the renamed `.inf`.
fn same_file(a: &str, b: &str) -> bool {
    let name = |p: &str| {
        let n = p.rsplit('/').next().unwrap_or(p).to_ascii_lowercase();
        n.strip_suffix(".bak")
            .map(|s| format!("{s}.inf"))
            .unwrap_or(n)
    };
    name(a) == name(b)
}

// Says that `used` stands in for `failed`, a different file.
fn note_replaced(failed: Option<&str>, used: &str) {
    if let Some(lost) = failed.filter(|p| !same_file(p, used)) {
        tracing::warn!(target: "freemkv::disc", lost, used, "an AACS file is lost; a different one is used in its place and may not fit this disc's titles");
    }
}

/// Walk an AACS role's candidate paths, returning the first that reads and is not blank.
///
/// `/AACS/DUPLICATE/` copies every managed file. A missing candidate, a `DiscRead`, an `IoError`
/// and a copy whose first sector is all zeros, as a lost one is in an image, move on to the next.
/// A copy with such a sector among its data gives way only to a whole copy of the same file. With none
/// left: the `IoError` (a bad range, or a dead drive), else the first blank copy, else the
/// `DiscRead`, else `AacsNoKeys`. A Stop, a gone source or a reported transport failure ends the
/// walk at once, as does any other error unless a copy is in hand.
pub(crate) fn read_first<S, F>(candidates: &[S], mut read: F) -> crate::error::Result<Vec<u8>>
where
    S: AsRef<str>,
    F: FnMut(&str) -> crate::error::Result<Vec<u8>>,
{
    let mut deferred: Option<crate::error::Error> = None;
    let mut blank: Option<Vec<u8>> = None;
    let mut holed: Option<(&str, Vec<u8>)> = None;
    // The first path that did not read or was blank.
    let mut failed: Option<&str> = None;
    for path in candidates {
        let path: &str = path.as_ref();
        // Only a whole copy of the same file is better than one with a lost sector.
        if holed.as_ref().is_some_and(|(p, _)| !same_file(p, path)) {
            continue;
        }
        match read(path) {
            Ok(buf) if starts_blank(&buf) => {
                tracing::warn!(target: "freemkv::disc", path, "AACS file starts blank; trying its next copy");
                blank.get_or_insert(buf);
                failed.get_or_insert(path);
            }
            Ok(buf) if lost_inside(&buf) || key_block_lost(path, &buf) => {
                tracing::warn!(target: "freemkv::disc", path, "AACS file holds an all-zero sector where its data must be, as a lost one is; a whole copy is preferred");
                holed.get_or_insert((path, buf));
            }
            Ok(buf) => {
                note_replaced(failed, path);
                return Ok(buf);
            }
            // An image's bad range, or a dead drive, which fails the next copy as well.
            Err(e @ crate::error::Error::IoError { .. }) => {
                failed.get_or_insert(path);
                tracing::warn!(target: "freemkv::disc", path, error_code = e.code(), "an AACS file cannot be read; trying the next one");
                deferred = Some(e);
            }
            Err(e) if crate::whole_disc::fatal(&e) => return Err(e),
            // A blank copy is in hand: only a Stop or a dead source is worse than it.
            Err(_) if blank.is_some() || holed.is_some() => {}
            Err(crate::error::Error::UdfNotFound { .. }) => {}
            Err(e @ crate::error::Error::DiscRead { .. }) => {
                failed.get_or_insert(path);
                tracing::warn!(target: "freemkv::disc", path, error_code = e.code(), "an AACS file cannot be read; trying the next one");
                if !matches!(deferred, Some(crate::error::Error::IoError { .. })) {
                    deferred = Some(e);
                }
            }
            Err(e) => return Err(e),
        }
    }
    if let Some((path, buf)) = holed {
        note_replaced(failed, path);
        return Ok(buf);
    }
    if let Some(e @ crate::error::Error::IoError { .. }) = deferred {
        return Err(e);
    }
    if let Some(buf) = blank {
        return Ok(buf);
    }
    Err(deferred.unwrap_or(crate::error::Error::AacsNoKeys))
}

// The module structure IS the public API — consumers import from the owning module
// (e.g. `aacs::content::is_clean`). A small set of flat re-exports below is kept
// for the unit length, the VUK derivation and the typed key primitives downstream crates name.
/// Every check the login makes on an AACS 1.0 host certificate: the first that fails.
pub use ::aacs::login::aacs1_host_cert_fault;
pub use content::ALIGNED_UNIT_LEN;
pub use derive::derive_vuk;
pub use types::{DeviceKey, HostCert, MediaKey, MediaSerial, ProcessingKey, UnitKey, Vid, Vuk};

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
