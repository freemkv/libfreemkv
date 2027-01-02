//! Test fixtures: key files and HD DVD packs in the clear, and the counters that tell how often
//! a key is expanded. Never in a release build.

use crate::crypto::aes_ecb_encrypt;
use crate::hddvd::{
    CPI_IN_GCI, Cpi, GCI_SUB_STREAM_ID, HLI_SUB_STREAM_ID, PACK_LEN, PACK_START, PRIVATE_STREAM_1,
    PRIVATE_STREAM_2, SYSTEM_HEADER,
};
use crate::mkb::AacsVersion;

pub use crate::crypto::{KEY_EXPANSIONS, UNIT_KEY_SCHEDULES};

const PADDING_STREAM: u8 = 0xBE;

/// Bytes before `Unit_Key_Block()` that hold the start address and the reserved
/// field: KS-12, "Unit_Key_Block_start_address … 32" then "Reserved for future use 96".
const HEADER_START: usize = 16;

/// A `Unit_Key_RO.inf` holding `encrypted_keys` (CPS units 1..=n) and one Title per
/// `title_cps` entry (its 1-based CPS unit number, KS-11), laid out per KS-12/13/14:
/// the header at byte 16, First Playback and Top Menu in CPS unit 1, then
/// `Unit_Key_Block()` at a 16-byte-aligned start address with each key after its two
/// 16-byte MACs. `version` sets the key stride (48 for AACS 1.0; 64 for 2.x, KS-25).
pub fn unit_key_ro(
    version: AacsVersion,
    encrypted_keys: &[[u8; 16]],
    title_cps: &[u16],
) -> Vec<u8> {
    let n_keys = u16::try_from(encrypted_keys.len()).expect("at most 65535 CPS units");
    let n_titles = u16::try_from(title_cps.len()).expect("at most 65535 titles");
    let header_end = HEADER_START + 10 + 4 * title_cps.len();
    let start = header_end.next_multiple_of(16);
    let stride = match version {
        AacsVersion::V10 => 48,
        AacsVersion::V20 | AacsVersion::V21 => 64,
    };
    let mut v = vec![0u8; start + 48 + stride * encrypted_keys.len().max(1)];
    v[..4].copy_from_slice(&(start as u32).to_be_bytes());
    // KS-13: Application_Type (= 01₁₆), Num_of_BD_Directory (= 01₁₆); FP @20, TM @22.
    v[HEADER_START] = 1;
    v[HEADER_START + 1] = 1;
    v[HEADER_START + 4..HEADER_START + 6].copy_from_slice(&1u16.to_be_bytes());
    v[HEADER_START + 6..HEADER_START + 8].copy_from_slice(&1u16.to_be_bytes());
    v[HEADER_START + 8..HEADER_START + 10].copy_from_slice(&n_titles.to_be_bytes());
    for (i, cps) in title_cps.iter().enumerate() {
        // KS-13: "(reserved) 16 … CPS_Unit_number for Title#J in Directory #I 16".
        let at = HEADER_START + 10 + 4 * i + 2;
        v[at..at + 2].copy_from_slice(&cps.to_be_bytes());
    }
    v[start..start + 2].copy_from_slice(&n_keys.to_be_bytes());
    for (i, key) in encrypted_keys.iter().enumerate() {
        // KS-14: 16-byte block head, "MAC of PMSN#I 128 … MAC of Device Binding Nonce#I 128".
        let at = start + 48 + stride * i;
        v[at..at + 16].copy_from_slice(key);
    }
    v
}

// A pack header with no stuffing, SCR and mux rate zero.
pub(crate) fn pack_header() -> Vec<u8> {
    let mut v = PACK_START.to_vec();
    v.extend_from_slice(&[0x44, 0, 0x04, 0, 0x04, 0x01, 0x01, 0x89, 0xC3, 0xF8]);
    v
}

// A PES packet with an empty optional header, `payload` bytes long.
fn pes(sid: u8, payload: &[u8]) -> Vec<u8> {
    let mut v = vec![0, 0, 1, sid];
    v.extend_from_slice(&((payload.len() + 3) as u16).to_be_bytes());
    v.extend_from_slice(&[0x80, 0x00, 0x00]);
    v.extend_from_slice(payload);
    v
}

// A padding packet filling the pack to 2048 bytes.
pub(crate) fn pad_to_pack(mut v: Vec<u8>) -> Vec<u8> {
    let left = PACK_LEN - v.len() - 6;
    v.extend_from_slice(&[0, 0, 1, PADDING_STREAM]);
    v.extend_from_slice(&(left as u16).to_be_bytes());
    v.resize(PACK_LEN, 0xFF);
    v
}

/// A synthetic CPI: KEY_VF `10`, `TITLE_KEY_PTR` = `ptr`, CH_PTR = `ch`.
pub fn cpi(ptr: u16, ch: u32) -> Cpi {
    let mut c = [0u8; 16];
    c[0] = 0x80;
    c[1..3].copy_from_slice(&ptr.to_be_bytes());
    c[4..8].copy_from_slice(&ch.to_be_bytes());
    c[8] = 0x80;
    Cpi(c)
}

/// An NV_PCK: system header, then a GCI packet carrying `cpi` at GCI data offset 12.
pub fn nav_pack(cpi: &Cpi) -> Vec<u8> {
    let mut v = pack_header();
    v.extend_from_slice(&[0, 0, 1, SYSTEM_HEADER, 0, 21]);
    v.extend_from_slice(&[0x80; 21]);
    let mut gci = vec![0, 0, 1, PRIVATE_STREAM_2, 0x01, 0x01, GCI_SUB_STREAM_ID];
    gci.extend_from_slice(&[0x11; CPI_IN_GCI]);
    gci.extend_from_slice(&cpi.0);
    gci.resize(6 + 0x101, 0);
    v.extend_from_slice(&gci);
    pad_to_pack(v)
}

/// A plaintext E-AC-3 audio pack: its first access unit (sync `0B 77`) at byte 400, then
/// padding from byte 1800. `seed` varies the Dtk bytes and the payload.
pub fn audio_pack(seed: u8) -> Vec<u8> {
    let mut v = pack_header();
    let hd_len = 1800 - v.len() - 6 - 3;
    let mut body: Vec<u8> = (0..hd_len).map(|i| (i as u8).wrapping_mul(seed)).collect();
    body[0] = 0xC0;
    body[1] = 1;
    // The pointer counts from its own last byte (body[3], pack byte 26).
    let ptr = 400 - 26;
    body[2..4].copy_from_slice(&(ptr as u16).to_be_bytes());
    body[400 - 23..400 - 21].copy_from_slice(&[0x0B, 0x77]);
    v.extend_from_slice(&pes(PRIVATE_STREAM_1, &body));
    pad_to_pack(v)
}

/// A plaintext video pack whose one PES fills the pack: no structural test applies.
pub fn video_pack(seed: u8) -> Vec<u8> {
    let mut v = pack_header();
    let n = PACK_LEN - v.len() - 9;
    let body: Vec<u8> = (0..n).map(|i| (i as u8) ^ seed).collect();
    v.extend_from_slice(&pes(0xE0, &body));
    v
}

/// An HL_PCK: no scrambling flag, whatever its EVOBU.
pub fn hl_pack() -> Vec<u8> {
    let mut v = pack_header();
    v.extend_from_slice(&[0, 0, 1, PRIVATE_STREAM_2, 0x07, 0xEC, HLI_SUB_STREAM_ID]);
    v.resize(PACK_LEN, 0x5A);
    v
}

/// A record of an MKB.
pub fn mkb_record(kind: u8, body: &[u8]) -> Vec<u8> {
    let len = (body.len() as u32 + 4).to_be_bytes();
    [&[kind, len[1], len[2], len[3]][..], body].concat()
}

/// The value an MKB has to prove `media_key`, `[C]` §3.2.5.1.4.
pub(crate) fn media_key_proof(media_key: &[u8; 16]) -> [u8; 16] {
    let mut proof = [0x11; 16];
    proof[..8].copy_from_slice(&[0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF]);
    aes_ecb_encrypt(media_key, &proof)
}

/// `media_key` as an MKB has it for the slot `uv`, which `processing_key` opens, `[C]` §3.2.4.
pub(crate) fn sealed_media_key(
    processing_key: &[u8; 16],
    media_key: &[u8; 16],
    uv: u32,
) -> [u8; 16] {
    let sealed = u128::from_be_bytes(*media_key) ^ u128::from(uv);
    aes_ecb_encrypt(processing_key, &sealed.to_be_bytes())
}

/// An MKB of AACS 1.0 from which `processing_key` leads to `media_key`.
pub fn mkb(version: u32, processing_key: &[u8; 16], media_key: &[u8; 16]) -> Vec<u8> {
    const NODE: u32 = 0x400;
    let mut kind = crate::mkb::MKB_TYPE_4_PRERECORDED.to_be_bytes().to_vec();
    kind.extend(version.to_be_bytes());
    let [a, b, c, d] = NODE.to_be_bytes();
    [
        mkb_record(0x10, &kind),
        mkb_record(0x81, &media_key_proof(media_key)),
        mkb_record(0x04, &[0, a, b, c, d]),
        mkb_record(0x05, &sealed_media_key(processing_key, media_key, NODE)),
    ]
    .concat()
}

/// `unit_key` as a key file has it: encrypted with the Volume Unique Key.
pub fn sealed_key(vuk: &[u8; 16], unit_key: &[u8; 16]) -> [u8; 16] {
    aes_ecb_encrypt(vuk, unit_key)
}

/// The Title Key File of an HD DVD playlist with `keys` (from 1), encrypted with `vuk`.
pub fn vtkf(playlist: &str, vuk: &[u8; 16], keys: &[(u32, [u8; 16])]) -> Vec<u8> {
    let mut file = crate::inf::VTKF_MAGIC.to_vec();
    file.extend(2480u32.to_be_bytes());
    file.extend(playlist.as_bytes());
    file.resize(2480 - 16, 0);
    for (number, key) in keys {
        let at = 0x80 + 36 * (*number as usize - 1);
        file[at] = 0x80;
        file[at + 4..at + 20].copy_from_slice(&sealed_key(vuk, key));
        file[at + 20..at + 36].fill(0xFF);
    }
    file.extend(crate::crypto::cmac(vuk, &file));
    file
}

/// A file of an HD DVD's menus in an AACS container, not encrypted yet.
pub fn container(kind: u8, title_key_ptr: u16, data: &[u8]) -> Vec<u8> {
    let mut file = b"AACS".to_vec();
    file.push(kind);
    file.extend(title_key_ptr.to_be_bytes());
    file.extend((data.len() as u32).to_be_bytes());
    file.extend(b"MENU.XAS");
    file.resize(crate::hddvd::FILE_DATA, 0);
    file.extend(data);
    file
}

/// The same as a disc has it: `name` and the data encrypted with `key` as `kind` asks for, and behind
/// them room for the hashes or the MAC.
pub fn encapsulated(
    kind: u8,
    title_key_ptr: u8,
    name: &[u8],
    data: &[u8],
    key: &[u8; 16],
) -> Vec<u8> {
    let mut file = container(kind, title_key_ptr.into(), data);
    let (start, name_len) = (crate::container::START_LEN, name.len());
    file[start..crate::hddvd::FILE_DATA].fill(0);
    file[start..start + name_len].copy_from_slice(name);
    let encrypted = match kind {
        0x01 | 0x11 => file.len() - start,
        0x21 => crate::hddvd::FILE_DATA - start,
        _ => 0,
    };
    let more = match kind {
        0x11 => 4 * (file.len() - start).div_ceil(512),
        0x02 => 16,
        0x12 => 4,
        _ => 0,
    };
    crate::crypto::aes_cbc_encrypt(key, &mut file[start..][..encrypted / 16 * 16]);
    file.resize(file.len() + more, 0xA5);
    file
}

/// A CPS Unit Usage File with the first two bytes of its Basic CCI and its number of titles,
/// `enhanced` the first eight of them.
pub fn cps_unit_usage(flags: [u8; 2], titles: u16, enhanced: u8) -> Vec<u8> {
    let mut file = vec![0; 2048];
    file[1] = 1;
    file[16..22].copy_from_slice(&[0x01, 0x01, 0x01, 0x00, 0, 132]);
    file[22..24].copy_from_slice(&flags);
    file[24..26].copy_from_slice(&titles.to_be_bytes());
    file[26] = enhanced;
    file
}
