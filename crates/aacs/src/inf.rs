//! The files of a disc that hold its encrypted keys (`Unit_Key_RO.inf`, `VTKF%%%.AACS`), the disc
//! hash made from them, and its Content Certificate.

use super::mkb::*;

/// A parsed `Unit_Key_RO.inf`, or the key file of an HD DVD.
pub struct UnitKeyFile {
    /// The [`disc_hash`] of the file.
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

// Prints no key, not even encrypted.
impl std::fmt::Debug for UnitKeyFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitKeyFile")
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

/// The SHA-1 of a disc's whole key file, by which key databases know the disc.
pub fn disc_hash(data: &[u8]) -> [u8; 20] {
    use sha1::{Digest, Sha1};
    Sha1::digest(data).into()
}

/// A disc hash as key databases write it: `0x` and capital hexadecimal digits.
pub fn disc_hash_hex(hash: &[u8; 20]) -> String {
    let mut s = String::with_capacity(42);
    s.push_str("0x");
    for b in hash {
        s.push_str(&format!("{b:02X}"));
    }
    s
}

/// Parses a `Unit_Key_RO.inf`. `None` when it is cut short of a key or a title it declares, or when
/// the sector in which its keys start is all zeros, as an image holds a lost one. A key in a later
/// lost sector is given as zeros.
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

    let be16 = |at: usize| Some(u16::from_be_bytes(*data.get(at..)?.first_chunk()?));
    let uk_pos = u32::from_be_bytes(*data.first_chunk()?) as usize;
    if crate::starts_blank(data.get(uk_pos - uk_pos % crate::SECTOR_BYTES..)?) {
        return None;
    }
    let num_uk = be16(uk_pos)?;
    let keys = (0..num_uk).map(|i| {
        let at = uk_pos.checked_add(48 + usize::from(i) * version.unit_key_stride())?;
        Some((u32::from(i) + 1, *data.get(at..)?.first_chunk()?))
    });
    let encrypted_keys = keys.collect::<Option<Vec<_>>>()?;

    // First Playback, Top Menu, a count, then the titles. A number that no key has is taken as 1.
    let mut title_cps_unit = Vec::new();
    if num_uk > 0 && data.len() >= 26 {
        let titles = (0..usize::from(be16(24)?)).map(|i| 28 + i * 4);
        for at in [20, 22].into_iter().chain(titles) {
            let unit = be16(at)?;
            title_cps_unit.push(if unit <= num_uk {
                unit.saturating_sub(1)
            } else {
                0
            });
        }
    }

    Some(UnitKeyFile {
        disc_hash: disc_hash(data),
        app_type: data[16],
        num_bdmv_dir: data[17],
        use_skb_mkb: data[18] & 0x80 != 0,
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

// The slots of a Title Key File, each with its number from 1.
fn vtkf_entries(file: &[u8]) -> impl Iterator<Item = (u32, &[u8; VTKF_ENTRY_LEN])> {
    let (entries, _) = file[VTKF_HEADER_LEN..].as_chunks::<VTKF_ENTRY_LEN>();
    (1..).zip(entries).take(VTKF_MAX_ENTRIES)
}

/// Parses an HD DVD `VTKF%%%.AACS` into what [`parse_unit_key_ro`] gives for a Blu-ray. Its MACs
/// are not checked: [`vtkf_title_keys`] does that.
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
    if data.len() < VTKF_HEADER_LEN + VTKF_MAX_ENTRIES * VTKF_ENTRY_LEN
        || !data.starts_with(VTKF_MAGIC)
    {
        return None;
    }
    let there = vtkf_entries(data).filter(|(_, entry)| entry[0] & VTKF_AV_FLG != 0);
    let keys = there.map(|(number, entry)| Some((number, *entry[VTKF_KEY_OFF..].first_chunk()?)));
    let encrypted_keys = keys.collect::<Option<Vec<_>>>()?;
    if encrypted_keys.is_empty() {
        return None;
    }

    Some(UnitKeyFile {
        disc_hash: disc_hash(data),
        app_type: 0,
        num_bdmv_dir: 0,
        use_skb_mkb: false,
        version: AacsVersion::V10,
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
    // BIFO: AV_FLG, then three bits that say what the key is bound to.
    let there = vtkf_entries(file).filter(|(_, entry)| entry[0] & 0xF0 == VTKF_AV_FLG);
    there
        .map(|(number, entry)| {
            let key = entry[VTKF_KEY_OFF..].first_chunk()?;
            Some((number, crate::derive::decrypt_unit_key(vuk, key)))
        })
        .collect()
}

/// Parses the key file of any disc: with [`parse_vtkf`] when it starts with [`VTKF_MAGIC`], else
/// with [`parse_unit_key_ro`].
pub fn parse_title_keys(data: &[u8], version: AacsVersion) -> Option<UnitKeyFile> {
    if data.starts_with(VTKF_MAGIC) {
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
    /// No layout of an AACS 2 certificate is published; players rely on it being the same.
    pub id: [u8; 6],
    /// The SHA-1 of the BD-J root certificate (`[BD]` §2.3.2.4). `None` when the disc has none,
    /// and for AACS 2.
    pub bdj_root_hash: Option<[u8; 20]>,
    /// The SHA-256 of the BD-J root certificate of an AACS 2 disc, where players look for it: no
    /// layout is published. `None` when the disc has none, and for AACS 1.
    pub bdj_root_hash_v2: Option<[u8; 32]>,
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
    Some(ContentCert {
        bus_encryption: data[1] & 0x80 != 0,
        version,
        id: data[14..20].try_into().ok()?,
        bdj_root_hash: bdj_root_hash(data).filter(|_| version == AacsVersion::V10),
        bdj_root_hash_v2: bdj_root_hash_v2(data).filter(|_| version != AacsVersion::V10),
    })
}

// 34 bytes of zeros, the hash, 34 more, then the number of CPS units and a hash for each.
fn bdj_root_hash_v2(cert: &[u8]) -> Option<[u8; 32]> {
    let section = u16::from_be_bytes(*cert.get(24..)?.first_chunk()?);
    let hash: [u8; 32] = *cert.get(60..)?.first_chunk()?;
    (section >= 66 && hash != [0; 32]).then_some(hash)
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
