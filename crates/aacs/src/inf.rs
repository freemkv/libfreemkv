//! AACS on-disc key-input files: `Unit_Key_RO.inf` parsing, the disc-hash
//! keydb lookup key, and the Content Certificate.
//! These turn raw disc files into the structures the key paths consume.

use super::mkb::*;

/// Parsed Unit_Key_RO.inf file.
pub struct UnitKeyFile {
    /// Disc hash (SHA1 of the entire file) — used as KEYDB lookup key
    pub disc_hash: [u8; 20],
    /// Application type (1 = BD-ROM)
    pub app_type: u8,
    /// Number of BDMV directories
    pub num_bdmv_dir: u8,
    /// Whether SKB MKB is used
    pub use_skb_mkb: bool,
    /// AACS generation this file's stride matches
    pub version: AacsVersion,
    /// Encrypted unit keys (CPS unit number, encrypted key)
    pub encrypted_keys: Vec<(u32, [u8; 16])>,
    /// 0-based index into `encrypted_keys` per title: entry 0 is First Playback, entry 1 Top
    /// Menu, entry `i + 2` the file's `i`-th title (from 0). Empty for an HD DVD title-key
    /// file, which has no such table, and when the file ends before it.
    pub title_cps_unit: Vec<u16>,
}

// Hand-written Debug that redacts the ENCRYPTED CPS unit keys a derive would print verbatim.
impl std::fmt::Debug for UnitKeyFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitKeyFile")
            // Disc hash is the public keydb lookup key, printed as hex.
            .field("disc_hash", &disc_hash_hex(&self.disc_hash))
            .field("app_type", &self.app_type)
            .field("num_bdmv_dir", &self.num_bdmv_dir)
            .field("use_skb_mkb", &self.use_skb_mkb)
            .field("version", &self.version)
            .field("encrypted_keys", &"<redacted>")
            .field("encrypted_keys_len", &self.encrypted_keys.len())
            .field("title_cps_unit", &self.title_cps_unit)
            .finish()
    }
}

/// Compute disc hash (SHA1 of Unit_Key_RO.inf content).
pub fn disc_hash(data: &[u8]) -> [u8; 20] {
    use sha1::{Digest, Sha1};
    let hash = Sha1::digest(data);
    let mut out = [0u8; 20];
    out.copy_from_slice(&hash);
    out
}

/// Format disc hash as hex string with 0x prefix (for KEYDB lookup).
pub fn disc_hash_hex(hash: &[u8; 20]) -> String {
    let mut s = String::with_capacity(42);
    s.push_str("0x");
    for b in hash {
        s.push_str(&format!("{b:02X}"));
    }
    s
}

/// Parse Unit_Key_RO.inf from raw bytes.
///
/// Format (from AACS spec):
/// ```text
///   [0..4]   BE32: offset to key storage area (uk_pos)
///   [16]     app_type (1 = BD-ROM)
///   [17]     num_bdmv_dir
///   [18]     bit 7: use_skb_mkb
///   [20..22] BE16: first_play CPS unit
///   [22..24] BE16: top_menu CPS unit
///   [24..26] BE16: num_titles
///   [26..]   title entries: 2 bytes padding + 2 bytes CPS unit, × num_titles
///
///   Key storage at uk_pos:
///   [uk_pos..uk_pos+2]   BE16: num_unit_keys
///   [uk_pos+48..]        encrypted keys, 16 bytes each
///                         AACS 1.0: 48-byte stride
///                         AACS 2.0 / 2.1: 64-byte stride (48 + 16 extra)
/// ```
pub fn parse_unit_key_ro(data: &[u8], version: AacsVersion) -> Option<UnitKeyFile> {
    if data.len() < 20 {
        return None;
    }

    let hash = disc_hash(data);

    // Header
    let app_type = data[16];
    let num_bdmv_dir = data[17];
    let use_skb_mkb = (data[18] >> 7) & 1 == 1;

    // Key storage offset
    let uk_pos = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    if uk_pos.checked_add(2)? > data.len() {
        return None;
    }

    // Number of unit keys
    let num_uk = u16::from_be_bytes([data[uk_pos], data[uk_pos + 1]]) as usize;
    if num_uk == 0 {
        return Some(UnitKeyFile {
            disc_hash: hash,
            app_type,
            num_bdmv_dir,
            use_skb_mkb,
            version,
            encrypted_keys: Vec::new(),
            title_cps_unit: Vec::new(),
        });
    }

    // Stride between keys
    let stride = version.unit_key_stride();

    // Validate size
    let keys_start = uk_pos.checked_add(48)?; // first key at uk_pos + 48
    if keys_start.checked_add(16)? > data.len() {
        return None;
    }

    // Extract encrypted keys (capacity clamped: num_uk is untrusted)
    let mut encrypted_keys = Vec::with_capacity(num_uk.min(data.len() / stride.max(1)));
    let mut pos = keys_start;
    for i in 0..num_uk {
        if pos + 16 > data.len() {
            break;
        }
        let mut key = [0u8; 16];
        key.copy_from_slice(&data[pos..pos + 16]);
        encrypted_keys.push(((i + 1) as u32, key));
        pos += stride;
    }

    // The loop `break`s if the buffer runs out mid-key; a short list means the .inf
    // is malformed/truncated — reject rather than silently mapping title CPS units
    // to fewer keys than the header declared.
    if encrypted_keys.len() != num_uk {
        return None;
    }

    // Title → CPS unit mapping (AACS Unit_Key_RO format): validates the on-disc
    // CPS value is in `1..=num_uk` (else zeroes it) and converts it from 1-based
    // to a safe, ready-to-use 0-based key index.
    let to_key_idx = |cps: u16| -> u16 {
        if cps >= 1 && cps as usize <= num_uk {
            cps - 1
        } else {
            0
        }
    };
    let mut title_cps_unit = Vec::new();
    if data.len() >= 26 {
        let first_play = u16::from_be_bytes([data[20], data[21]]);
        let top_menu = u16::from_be_bytes([data[22], data[23]]);
        let num_titles = u16::from_be_bytes([data[24], data[25]]) as usize;

        title_cps_unit.push(to_key_idx(first_play));
        title_cps_unit.push(to_key_idx(top_menu));

        for i in 0..num_titles {
            let off = 26 + i * 4 + 2; // 2 bytes padding + 2 bytes CPS unit
            // A declared title whose entry runs past the buffer means the .inf
            // is truncated — reject rather than silently returning a short
            // title→CPS map (mirrors the key-list truncation check above).
            if off + 2 > data.len() {
                return None;
            }
            let cps = u16::from_be_bytes([data[off], data[off + 1]]);
            title_cps_unit.push(to_key_idx(cps));
        }
    }

    Some(UnitKeyFile {
        disc_hash: hash,
        app_type,
        num_bdmv_dir,
        use_skb_mkb,
        version,
        encrypted_keys,
        title_cps_unit,
    })
}

/// HD DVD Video Title Key File (`VTKF%%%.AACS`) magic — "DVD_HD_V_TKF".
pub const VTKF_MAGIC: &[u8; 12] = b"DVD_HD_V_TKF";
/// Fixed header length before the first Title Key Entry (AACS HD DVD Book,
/// Table 3-8).
const VTKF_HEADER_LEN: usize = 0x80;
/// Title Key Entry stride (Table 3-8): 1-byte `BIFO` + 3 reserved + 16-byte
/// encrypted title key + 16-byte binding MAC = 36 bytes.
const VTKF_ENTRY_LEN: usize = 0x24;
/// Byte offset of the encrypted title key within an entry (after `BIFO` + 3
/// reserved).
const VTKF_KEY_OFF: usize = 4;
/// Number of Title Key Entry slots in a VTKF (Table 3-8): a fixed 64.
const VTKF_MAX_ENTRIES: usize = 64;
/// Length of the whole file (Table 3-8), its MAC the last 16 bytes.
const VTKF_LEN: usize = 2480;
/// `BIFO` bit 7 (`AV_FLG`): set = this slot carries an available title key.
const VTKF_AV_FLG: u8 = 0x80;

/// Parse an HD DVD `VTKF%%%.AACS` into the SAME [`UnitKeyFile`] a BD/UHD
/// `Unit_Key_RO.inf` yields — so the shared AACS crypto (`derive_unit_keys` →
/// `decrypt_unit_key(vuk, …)`) unwraps HD DVD title keys with no change.
///
/// Layout — AACS "HD DVD and DVD Pre-recorded Book" Table 3-8, a fixed
/// 2480-byte file:
/// ```text
///   [0x00..0x0C] magic "DVD_HD_V_TKF"
///   [0x0C..0x10] BE32 HD_VTKF_SIZE (2480)
///   [0x10..0x1C] associated playlist name ("VPLST%%%.XPL")
///   [0x1C..0x80] reserved
///   [0x80..]     64 entries × 36 bytes:
///                  BIFO (1) | reserved (3) | ENCRYPTED title key (16) | binding MAC (16)
///                  BIFO bit 7 (AV_FLG) set = this slot holds a title key
///                  (pre-recorded discs fill the binding MAC with 0xFF)
///   [0x9A0..2480] 16-byte TKF MAC (CMAC keyed by Kvu — NOT a key)
/// ```
/// An absent slot is SKIPPED (not a terminator): the 1-based slot index IS
/// the CPS unit number, so `title_cps_unit` is left empty (playlist-owned).
pub fn parse_vtkf(data: &[u8]) -> Option<UnitKeyFile> {
    // A file cut inside the entry table would silently lose its later slots' keys.
    if data.len() < VTKF_HEADER_LEN + VTKF_MAX_ENTRIES * VTKF_ENTRY_LEN || &data[..12] != VTKF_MAGIC
    {
        return None;
    }
    // SHA1 of the WHOLE file — the KEYDB lookup key. BackupHDDVD-family key
    // databases index an HD DVD disc by SHA1(VTKF000.AACS), the same role the
    // BD disc_hash plays for `Unit_Key_RO.inf`.
    let hash = disc_hash(data);

    let mut encrypted_keys = Vec::new();
    for n in 0..VTKF_MAX_ENTRIES {
        let pos = VTKF_HEADER_LEN + n * VTKF_ENTRY_LEN;
        // AV_FLG clear = empty slot: skip it, but keep the slot index as the CPS
        // number (do NOT break — a gap must not renumber the keys that follow).
        if data[pos] & VTKF_AV_FLG == 0 {
            continue;
        }
        let mut key = [0u8; 16];
        key.copy_from_slice(&data[pos + VTKF_KEY_OFF..pos + VTKF_KEY_OFF + 16]);
        encrypted_keys.push((n as u32 + 1, key));
    }
    if encrypted_keys.is_empty() {
        return None;
    }

    Some(UnitKeyFile {
        disc_hash: hash,
        app_type: 0,     // HD DVD VTKF carries no BD-ROM app_type
        num_bdmv_dir: 0, // BD-only concept
        use_skb_mkb: false,
        version: AacsVersion::V10, // HD DVD is always AACS 1.0
        encrypted_keys,
        title_cps_unit: Vec::new(),
    })
}

/// The Title Keys of an HD DVD playlist (`VPLST000.XPL`) from its Title Key File and the Volume
/// Unique Key, each with its number from 1. `None` when the file is damaged, belongs to another
/// playlist, or has a MAC that is not made with this key, which tells a wrong key.
/// A key that is bound to more than the volume, which a pressed disc has not, is left out.
pub fn vtkf_title_keys(
    file: &[u8],
    playlist: &str,
    vuk: &[u8; 16],
) -> Option<Vec<(u32, [u8; 16])>> {
    let (file, mac) = file.get(..VTKF_LEN)?.split_last_chunk::<16>()?;
    if !file.starts_with(VTKF_MAGIC)
        || file[0x0C..0x10] != (VTKF_LEN as u32).to_be_bytes()
        || file[0x10..0x1C] != *playlist.as_bytes()
        || crate::crypto::cmac(vuk, file) != *mac
    {
        return None;
    }
    let (entries, _) = file[VTKF_HEADER_LEN..].as_chunks::<VTKF_ENTRY_LEN>();
    let entries = (1..).zip(entries).take(VTKF_MAX_ENTRIES);
    // BIFO: AV_FLG, then three bits that say what the key is bound to.
    let there = entries.filter(|(_, entry)| entry[0] & 0xF0 == VTKF_AV_FLG);
    there
        .map(|(number, entry)| {
            let key = entry[VTKF_KEY_OFF..].first_chunk()?;
            Some((number, crate::derive::decrypt_unit_key(vuk, key)))
        })
        .collect()
}

/// Parse a disc's title-key file, dispatching on the self-describing magic:
/// an HD DVD `VTKF000.AACS` (`DVD_HD_V_TKF`) → [`parse_vtkf`]; anything else is a
/// BD/UHD `Unit_Key_RO.inf` → [`parse_unit_key_ro`]. Both return the same
/// [`UnitKeyFile`], so every downstream AACS derivation stays container-agnostic
/// — the single seam where BD-vs-HD-DVD key layout is resolved (mirrors the key
/// service, which classifies HD DVD by the very same magic).
pub fn parse_title_keys(data: &[u8], version: AacsVersion) -> Option<UnitKeyFile> {
    if data.len() >= 12 && &data[..12] == VTKF_MAGIC {
        parse_vtkf(data)
    } else {
        parse_unit_key_ro(data, version)
    }
}

/// AACS Content Certificate — identifies disc AACS version and features.
#[derive(Debug)]
pub struct ContentCert {
    /// Bus encryption enabled flag
    pub bus_encryption: bool,
    /// AACS generation indicated by the certificate type byte.
    ///
    /// Cert type `0x00` → [`AacsVersion::V10`], `0x10` → [`AacsVersion::V20`];
    /// any other type does not parse. The certificate alone cannot distinguish
    /// V20 from V21: only the MKB type does (`MkbType::CategoryC21`).
    pub version: AacsVersion,
    /// The Content Certificate ID: Applicant ID and Content Sequence Number (`[BD]` Table 2-1).
    /// `None` for AACS 2, whose certificate has no published layout.
    pub id: Option<[u8; 6]>,
    /// The SHA-1 of the BD-J root certificate (`[BD]` §2.3.2.4). `None` when the disc has none,
    /// and for AACS 2.
    pub bdj_root_hash: Option<[u8; 20]>,
}

/// Parse a Content Certificate (ContentXXX.cer) file.
pub fn parse_content_cert(data: &[u8]) -> Option<ContentCert> {
    if data.len() < 20 {
        return None;
    }

    // An image holds a lost sector as zeros, and type 0x00 is a valid one: that is no certificate.
    if super::starts_blank(data) {
        return None;
    }

    // Layout: [0] type, [1] bit7 BEE flag, [14..20] certificate ID. Only observed types
    // parse: 0x10 AACS2, 0x00 AACS1 (HD DVD's 0x00 is reverse-engineered from
    // retail discs); anything else is None.
    let version = match data[0] {
        0x00 => AacsVersion::V10,
        0x10 => AacsVersion::V20,
        _ => return None,
    };
    // The flag is bit 7 of byte 1, NOT bit 0. Reading bit 0 (the prior bug) made
    // a bus-encrypted cert (byte1=0x80) read as `false`, defeating the
    // AacsBusKeyUnavailable fail-loud gate in disc/encrypt.rs.
    let bus_encryption = (data[1] >> 7) & 1 == 1;

    let published = version == AacsVersion::V10;
    Some(ContentCert {
        bus_encryption,
        version,
        id: data[14..20].try_into().ok().filter(|_| published),
        bdj_root_hash: published.then(|| bdj_root_hash(data)).flatten(),
    })
}

/// What the certificate of an AACS 2 disc seems to say. Its layout is not published: this is how
/// players read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Aacs2Cert {
    /// The Content Certificate ID, as in AACS 1.
    pub id: [u8; 6],
    /// The SHA-256 of the BD-J root certificate. `None` when the disc has none.
    pub bdj_root_hash: Option<[u8; 32]>,
}

/// Reads the certificate (`ContentXXX.cer`) of an AACS 2 disc, `None` for any other.
pub fn parse_aacs2_cert(data: &[u8]) -> Option<Aacs2Cert> {
    if parse_content_cert(data)?.version == AacsVersion::V10 {
        return None;
    }
    // 34 bytes of zeros, the hash, 34 more, then the number of CPS units and a hash for each.
    let specific = u16::from_be_bytes(*data.get(24..)?.first_chunk()?);
    let hash = data.get(60..).and_then(<[u8]>::first_chunk).copied();
    Some(Aacs2Cert {
        id: data[14..20].try_into().ok()?,
        bdj_root_hash: hash.filter(|hash| specific >= 66 && *hash != [0; 32]),
    })
}

// `[BD]` Table 2-1: the format-specific section (its length at byte 24) is a manifest hash, the
// BD-J root hash (zeros: no such certificate), and a count of CPS units with a hash for each.
fn bdj_root_hash(cert: &[u8]) -> Option<[u8; 20]> {
    let be16 = |at: usize| {
        let b = cert.get(at..at + 2)?;
        Some(usize::from(u16::from_be_bytes([b[0], b[1]])))
    };
    if be16(24)? != 42 + 20 * be16(66)? {
        return None;
    }
    let hash: [u8; 20] = cert[46..66].try_into().ok()?;
    (hash != [0; 20]).then_some(hash)
}

#[cfg(test)]
#[path = "inf_vtkf_tests.rs"]
mod vtkf_tests;

#[cfg(test)]
#[path = "inf_unit_key_ro_tests.rs"]
mod unit_key_ro_tests;

#[cfg(test)]
#[path = "inf_content_cert_tests.rs"]
mod content_cert_tests;
