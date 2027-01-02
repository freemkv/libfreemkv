//! HD DVD pack encryption: `[HD]` = AACS "HD DVD and DVD Pre-recorded Book", Final Rev 0.952.
//!
//! An EVOB is encrypted per 2048-byte pack (`[HD]` §4.3.2): bytes 0..128 are the Unencrypted
//! Portion, bytes 128..2048 the Encrypted Portion, CBC-encrypted under the AACS IV with the
//! Content Key `Kc = AES-G(Kt, Dtk || CPI_lsb96)`. `Dtk` is pack bytes 84..88 (Table 4-7).
//! `Kt` is the Title Key that `TITLE_KEY_PTR` of the EVOBU's CPI names (Table 4-2), and the CPI
//! rides in the GCI packet of the NV_PCK that leads every EVOBU. A pack is encrypted when its
//! `PES_scrambling_control` is `01` (§4.3.2); an HL_PCK is always encrypted while KEY_VF is
//! `01` or `10` (§4.3.2). NV_PCK and ADV_PCK are never encrypted (§4.3.1).

use crate::SECTOR_BYTES;
use crate::crypto::{
    aes_ecb_decrypt_with_cipher, cbc_decrypt_blocks, new_cipher_for, new_decrypt_cipher,
};

/// One HD DVD pack: a 2048-byte sector.
pub const PACK_LEN: usize = SECTOR_BYTES;
/// `[HD]` §4.3.2: "the first 128 bytes are called the Unencrypted Portion".
pub(crate) const CLEAR_LEN: usize = 128;
// `[HD]` Table 4-7: Title Key Data (Dtk) is bytes 84..=87 of the pack.
const DTK_OFF: usize = 84;
// The start code of a pack, and the stream ids of 13818-1 that matter here.
pub(crate) const PACK_START: [u8; 4] = [0, 0, 1, 0xBA];
pub(crate) const SYSTEM_HEADER: u8 = 0xBB;
pub(crate) const PRIVATE_STREAM_1: u8 = 0xBD;
pub(crate) const PRIVATE_STREAM_2: u8 = 0xBF;
// private_stream_2 sub_stream_ids: the GCI packet of an NV_PCK, and an HL_PCK.
pub(crate) const GCI_SUB_STREAM_ID: u8 = 0x04;
pub(crate) const HLI_SUB_STREAM_ID: u8 = 0x08;
// The CPI is 16 bytes at offset 12 of the GCI data (after its sub_stream_id). The HD DVD-Video
// book that fixes it is not public; measured on encrypted discs (pack offset 60 of an NV_PCK).
pub(crate) const CPI_IN_GCI: usize = 12;
const SCRAMBLE_MASK: u8 = 0x30;

// Whether packets of this stream id have the optional PES header with its flags byte (13818-1).
fn has_pes_header(sid: u8) -> bool {
    matches!(sid, 0xBD..=0xFE) && !matches!(sid, 0xBE | 0xBF | 0xF0 | 0xF1 | 0xF2 | 0xF8)
}

/// The 16-byte Content Protection Information of an EVOBU (`[HD]` §4.2, Tables 4-1 and 4-2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cpi(pub [u8; 16]);

impl Cpi {
    /// `KEY_VF` (Table 4-2): `0b10` the Title Key Pointer is valid, `0b01` the Segment Key
    /// Pointer, `0b00` neither.
    pub fn key_vf(&self) -> u8 {
        self.0[0] >> 6
    }

    /// `TITLE_KEY_PTR` (Table 4-2): the 1-based Title Key entry of the Title Key File.
    pub fn title_key_ptr(&self) -> u32 {
        u32::from(u16::from_be_bytes([self.0[1], self.0[2]]))
    }
}

/// What a pack is, as far as decryption is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackKind {
    /// An NV_PCK, with the CPI of its GCI packet when one parses.
    Nav(Option<Cpi>),
    /// A PES pack whose `PES_scrambling_control` is not `00`.
    Scrambled,
    /// An HL_PCK: encrypted whenever its EVOBU's KEY_VF is `01` or `10`.
    Highlight,
    /// Anything else: never encrypted.
    Clear,
}

/// Whether `pack` is an NV_PCK with a CPI, which only an HD DVD has: scrambled packs beside it
/// are AACS, not CSS.
pub fn has_cpi(pack: &[u8]) -> bool {
    matches!(classify(pack), PackKind::Nav(Some(_)))
}

// Offset of the first packet after an MPEG-2 pack header (with its stuffing), or `None`.
fn first_packet(pack: &[u8]) -> Option<usize> {
    if pack.len() < 14 || pack[..4] != PACK_START || pack[4] & 0xC0 != 0x40 {
        return None;
    }
    Some(14 + usize::from(pack[13] & 0x07))
}

/// Classify one pack. A slice shorter than a pack is judged on the bytes it holds.
pub fn classify(pack: &[u8]) -> PackKind {
    let Some(o) = first_packet(pack) else {
        return PackKind::Clear;
    };
    if pack.len() < o + 7 || pack[o..o + 3] != [0, 0, 1] {
        return PackKind::Clear;
    }
    match pack[o + 3] {
        SYSTEM_HEADER => PackKind::Nav(nav_cpi(pack, o)),
        PRIVATE_STREAM_2 if pack[o + 6] == HLI_SUB_STREAM_ID => PackKind::Highlight,
        sid if has_pes_header(sid) && pack[o + 6] & 0xC0 == 0x80 => {
            match pack[o + 6] & SCRAMBLE_MASK {
                0 => PackKind::Clear,
                _ => PackKind::Scrambled,
            }
        }
        _ => PackKind::Clear,
    }
}

/// Whether the sector is no pack at all: zero-filled, or damaged in its pack header or first
/// start code. An EVOB is a run of packs (`[HD]` §4.3.2), so whatever was here is lost, and it
/// may have been an NV_PCK.
pub fn is_hole(pack: &[u8]) -> bool {
    first_packet(pack).is_none_or(|o| pack.get(o..o + 3) != Some(&[0, 0, 1][..]))
}

// The CPI of the GCI packet in an NV_PCK whose first packet (the system header) is at `o`.
fn nav_cpi(pack: &[u8], mut q: usize) -> Option<Cpi> {
    while q + 7 <= pack.len() && pack[q..q + 3] == [0, 0, 1] {
        let len = usize::from(u16::from_be_bytes([pack[q + 4], pack[q + 5]]));
        if pack[q + 3] == PRIVATE_STREAM_2 && pack[q + 6] == GCI_SUB_STREAM_ID {
            if len < 1 + CPI_IN_GCI + 16 {
                return None;
            }
            let at = q + 7 + CPI_IN_GCI;
            return Some(Cpi(pack.get(at..at + 16)?.try_into().ok()?));
        }
        q += 6 + len;
    }
    None
}

/// Whether `pack` must be decrypted under an EVOBU whose CPI is `cpi`.
pub fn needs_key(kind: PackKind, cpi: Option<&Cpi>) -> bool {
    match kind {
        PackKind::Scrambled => true,
        PackKind::Highlight => cpi.is_some_and(|c| matches!(c.key_vf(), 0b01 | 0b10)),
        PackKind::Nav(_) | PackKind::Clear => false,
    }
}

// `[HD]` §4.3.2: `Kc = AES-G(Kt, Dtk || CPI_lsb96)`, `Dtk` = pack bytes 84..88, under the Title
// Key's prebuilt schedule: AES-G(k, d) = AES-128D(k, d) ⊕ d.
fn content_key(title_key: &aes::Aes128, pack: &[u8], cpi: &Cpi) -> [u8; 16] {
    let mut d = [0u8; 16];
    d[..4].copy_from_slice(&pack[DTK_OFF..DTK_OFF + 4]);
    d[4..].copy_from_slice(&cpi.0[4..]);
    let mut kc = aes_ecb_decrypt_with_cipher(title_key, &d);
    kc.iter_mut().zip(d).for_each(|(k, x)| *k ^= x);
    kc
}

// A file in an AACS container: "AACS", its kind, the number of its Title Key, the length of its
// data, its name, then zeros up to the data. Not in `[HD]`: measured on discs.
const FILE_KEY_PTR: usize = 5;
const FILE_LEN: usize = 7;
const FILE_CIPHERTEXT: usize = 11;
/// Where the data of a file in an AACS container starts.
pub const FILE_DATA: usize = 283;

/// What an encrypted file of an HD DVD's menus says of itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileHeader {
    /// The 1-based Title Key of the playlist it is used with.
    pub title_key_ptr: u32,
    /// The bytes of the file itself, from [`FILE_DATA`] on.
    pub len: usize,
}

/// The header of `file`, a whole AACS container; `None` for anything else, a container that is not
/// encrypted, and one that is cut short.
pub fn file_header(file: &[u8]) -> Option<FileHeader> {
    let head = file.get(..FILE_DATA)?;
    // 0x11 is a text file that a content hash table lists.
    if !head.starts_with(b"AACS") || !matches!(head[4], 0x01 | 0x11) {
        return None;
    }
    let len = u32::from_be_bytes(*head[FILE_LEN..].first_chunk()?) as usize;
    (len <= file.len() - FILE_DATA).then_some(FileHeader {
        title_key_ptr: u16::from_be_bytes(*head[FILE_KEY_PTR..].first_chunk()?).into(),
        len,
    })
}

// What is encrypted of a container: its name on, in whole blocks. The last few bytes stay clear.
fn file_ciphertext(file: &mut [u8]) -> Option<&mut [u8]> {
    let end = FILE_DATA + file_header(file)?.len;
    let blocks = (end - FILE_CIPHERTEXT) / 16;
    file[FILE_CIPHERTEXT..].get_mut(..blocks * 16)
}

/// Test helper, the inverse of [`PackCipher::decrypt_file`].
#[cfg(any(test, feature = "test-util"))]
pub fn encrypt_file(file: &mut [u8], title_key: &[u8; 16]) {
    let data = file_ciphertext(file).expect("an AACS container");
    crate::crypto::aes_cbc_encrypt(title_key, data);
}

/// A Title Key made ready for use; make one per key, not one per pack.
#[derive(Clone)]
pub struct PackCipher(aes::Aes128);

impl PackCipher {
    /// Makes `title_key` ready.
    pub fn new(title_key: &[u8; 16]) -> Self {
        Self(new_cipher_for(title_key))
    }

    /// Decrypts one whole pack in place (`[HD]` §4.3.4 step 3) and marks a PES pack unscrambled.
    /// Bytes 0..128 are never touched but for that flag. A short slice is left alone. Ask
    /// [`needs_key`] before.
    pub fn decrypt(&self, pack: &mut [u8], cpi: &Cpi) {
        if pack.len() != PACK_LEN {
            return;
        }
        let kc = content_key(&self.0, pack, cpi);
        cbc_decrypt_blocks(&new_decrypt_cipher(&kc), &mut pack[CLEAR_LEN..]);
        clear_scrambling(pack);
    }

    /// Decrypts a whole AACS container in place; its data is at [`FILE_DATA`]. `false` when
    /// [`file_header`] finds none. Whether the key is the right one does not show.
    pub fn decrypt_file(&self, file: &mut [u8]) -> bool {
        let data = file_ciphertext(file);
        data.map(|data| cbc_decrypt_blocks(&self.0, data)).is_some()
    }
}

/// The Title Keys of a playlist, for the packs of its streams in their order and the files of its
/// menus. It keeps the CPI of the last NV_PCK, which holds for the packs that follow.
#[derive(Clone, Default)]
pub struct Playlist {
    titles: Vec<(u32, PackCipher)>,
    cpi: Option<Cpi>,
}

impl Playlist {
    /// Makes Title Keys ready, each with the number that `TITLE_KEY_PTR` has for it.
    pub fn new(keys: &[(u32, [u8; 16])]) -> Self {
        let titles = keys.iter().map(|(n, key)| (*n, PackCipher::new(key)));
        Playlist {
            titles: titles.collect(),
            cpi: None,
        }
    }

    fn title(&self, number: u32) -> Option<&PackCipher> {
        let title = self.titles.iter().find(|title| title.0 == number);
        title.map(|title| &title.1)
    }

    /// Decrypts the next pack in place, when it is encrypted. `false` without a key for it, and
    /// for a sector that is no pack; it is unchanged then.
    pub fn decrypt(&mut self, pack: &mut [u8]) -> bool {
        if is_hole(pack) {
            return false;
        }
        let kind = classify(pack);
        if let PackKind::Nav(Some(cpi)) = kind {
            self.cpi = Some(cpi);
        }
        if !needs_key(kind, self.cpi.as_ref()) {
            return true;
        }
        let cpi = self.cpi.filter(|cpi| cpi.key_vf() == 0b10);
        let key = cpi.and_then(|cpi| Some((self.title(cpi.title_key_ptr())?, cpi)));
        key.map(|(key, cpi)| key.decrypt(pack, &cpi)).is_some()
    }

    /// Decrypts a whole AACS container in place, see [`PackCipher::decrypt_file`]. `false` when it
    /// is none, or without a key for it.
    pub fn decrypt_file(&self, file: &mut [u8]) -> bool {
        let key = file_header(file).and_then(|header| self.title(header.title_key_ptr));
        key.is_some_and(|key| key.decrypt_file(file))
    }
}

// `[HD]` §4.3.2: "Otherwise, the PES_scrambling_control shall be 00₂": true of the plaintext.
fn clear_scrambling(pack: &mut [u8]) {
    if let Some(o) = first_packet(pack)
        && pack.len() >= o + 7
        && has_pes_header(pack[o + 3])
        && pack[o + 6] & 0xC0 == 0x80
    {
        pack[o + 6] &= !SCRAMBLE_MASK;
    }
}

/// Test helper, the exact inverse of [`PackCipher::decrypt`]: sets the scrambling flag of a PES
/// pack, then CBC-encrypts bytes 128..2048 (`[HD]` §4.3.2, `Ce = AES-128CBCE(Kc, C)`).
#[cfg(any(test, feature = "test-util"))]
pub fn encrypt_pack(pack: &mut [u8], title_key: &[u8; 16], cpi: &Cpi) {
    if let Some(o) = first_packet(pack)
        && has_pes_header(pack[o + 3])
    {
        pack[o + 6] = (pack[o + 6] & !SCRAMBLE_MASK) | 0x10;
    }
    let kc = content_key(&new_cipher_for(title_key), pack, cpi);
    crate::crypto::aes_cbc_encrypt(&kc, &mut pack[CLEAR_LEN..]);
}

/// Structural proof that a pack's bytes past 128 are plaintext, for key proof and verify.
///
/// `Some(false)` when a test that random bytes pass about once in 2^16 fails: a PES or padding
/// start code where the chain of packet lengths puts one at or past byte 128, or the AC-3 /
/// E-AC-3 sync word where a `private_stream_1` first-access-unit pointer lands at or past it.
/// `Some(true)` when such a test ran and passed, `None` when none applied (most video packs,
/// whose one PES fills the pack).
pub fn payload_check(pack: &[u8]) -> Option<bool> {
    if pack.len() != PACK_LEN {
        return None;
    }
    let mut q = first_packet(pack)?;
    let mut tested = false;
    while q + 6 <= PACK_LEN {
        if pack[q..q + 3] != [0, 0, 1] {
            // A broken chain in the clear head proves nothing about the key.
            return (q >= CLEAR_LEN).then_some(false).or(tested.then_some(true));
        }
        tested |= q >= CLEAR_LEN;
        let len = usize::from(u16::from_be_bytes([pack[q + 4], pack[q + 5]]));
        if pack[q + 3] == PRIVATE_STREAM_1 {
            match ac3_sync_check(pack, q, len) {
                Some(false) => return Some(false),
                Some(true) => tested = true,
                None => {}
            }
        }
        q += 6 + len;
    }
    tested.then_some(true)
}

// The AC-3 / E-AC-3 sync word at the first access unit of a private_stream_1 packet at `q`.
// Sub-stream ids 0x80-0x87 (AC-3) and 0xC0-0xC7 (E-AC-3); the pointer counts from its own
// last byte, as on DVD.
fn ac3_sync_check(pack: &[u8], q: usize, len: usize) -> Option<bool> {
    if pack.get(q + 6)? & 0xC0 != 0x80 {
        return None;
    }
    let hd = q + 9 + usize::from(*pack.get(q + 8)?);
    let sub = *pack.get(hd)?;
    if !matches!(sub, 0x80..=0x87 | 0xC0..=0xC7) || hd + 4 > PACK_LEN {
        return None;
    }
    let ptr = usize::from(u16::from_be_bytes([pack[hd + 2], pack[hd + 3]]));
    let at = hd + 3 + ptr;
    let end = (q + 6 + len).min(PACK_LEN);
    (ptr != 0 && at >= CLEAR_LEN && at + 2 <= end).then(|| pack[at..at + 2] == [0x0B, 0x77])
}

#[cfg(test)]
#[path = "hddvd_tests.rs"]
mod tests;
