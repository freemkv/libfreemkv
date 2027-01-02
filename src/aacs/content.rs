//! The AACS unit checks by container: a Blu-ray or UHD stream is judged in aligned units
//! (`aacs::content`), an HD DVD pack by pack (`aacs::hddvd`).

use super::hddvd::{PackKind, classify, payload_check};
use crate::consts::SECTOR_BYTES;
use crate::disc::ContentFormat;
use ::aacs::content as ts;

pub use ::aacs::content::{ALIGNED_UNIT_LEN, encrypt_unit, ts_sync_count};
// Decrypting stays inside this crate: `keys::public_api_cannot_decrypt_aacs`.
pub(crate) use ::aacs::content::{BusCipher, UnitCipher, ts_key_opens};
#[cfg(test)]
pub(crate) use ::aacs::content::{cpi_cleared, encrypt_bus};

/// An AACS aligned unit spans this many 2048-byte sectors (3).
pub const ALIGNED_UNIT_SECTORS: u32 = (ALIGNED_UNIT_LEN / SECTOR_BYTES) as u32;

/// Whether AACS keys content of `format` per pack, as on an HD DVD (`.evo`): numbered by the CPI's
/// TITLE_KEY_PTR and proven on decrypted packs (`[HD]` §4.3.2), not on BD's CPI-flagged units.
pub(crate) fn per_pack(format: ContentFormat) -> bool {
    format == ContentFormat::MpegPs
}

/// Whether `lba` sits on an AACS aligned-unit boundary, measured **relative to
/// the encrypted region's base LBA** (`unit_base` = the clip/extent `start_lba`,
/// NOT absolute disc LBA 0). This is the SINGLE source of truth used by the
/// decrypt-on-read gate, the mux read paths, and key validation — never
/// absolute `lba % 3`.
///
/// `saturating_sub` keeps `lba < unit_base` well-defined (clamped to 0, a unit boundary)
/// instead of a `wrapping_sub` mod-3 underflow trap.
pub fn is_unit_aligned(lba: u32, unit_base: u32) -> bool {
    lba.saturating_sub(unit_base)
        .is_multiple_of(ALIGNED_UNIT_SECTORS)
}

/// The AUTHORITATIVE AACS "is this aligned unit encrypted?" signal, per
/// container: for `BdTs` the Copy Permission Indicator of a whole unit
/// ([`is_encrypted`](::aacs::content::is_encrypted)); for `MpegPs` (HD-DVD `.evo`) whether any
/// pack of the slice has a `PES_scrambling_control` other than `00` (`[HD]` §4.3.2 writes `01`,
/// and encrypts per pack, so every pack is judged, not the first).
///
/// Readable WITHOUT a key. Only meaningful when `unit` is read at the correct
/// clip-FILE-anchored boundary.
pub fn aacs_unit_encrypted(unit: &[u8], format: ContentFormat) -> bool {
    match format {
        ContentFormat::BdTs => ts::is_encrypted(unit),
        ContentFormat::MpegPs | ContentFormat::DvdPs => any_pack_scrambled(unit),
        // A format nobody can judge is never passed on as clear.
        _ => true,
    }
}

// Whether any pack of `buf` (a trailing partial pack included) is flagged scrambled.
fn any_pack_scrambled(buf: &[u8]) -> bool {
    buf.chunks(SECTOR_BYTES)
        .any(|p| classify(p) == PackKind::Scrambled)
}

/// The AACS encrypted flag from an aligned unit's CLEAR seed, readable even on a
/// trailing PARTIAL unit (unlike [`aacs_unit_encrypted`], which requires a whole
/// 6144-byte unit for `BdTs`). Used to catch an
/// encrypted unit truncated across a buffer/extent boundary — a fragment we cannot
/// CBC-decrypt and must not emit as clear. `false` for a slice too short to hold
/// the flag byte. Same clip-anchored-read caveat as [`aacs_unit_encrypted`].
pub fn aacs_unit_seed_encrypted(unit: &[u8], format: ContentFormat) -> bool {
    match format {
        ContentFormat::BdTs => ts::seed_encrypted(unit),
        ContentFormat::MpegPs | ContentFormat::DvdPs => any_pack_scrambled(unit),
        _ => true,
    }
}

/// Clear the Copy_permission_indicator of a unit that is now plaintext (KU §5.4). `BdTs`
/// only; HD DVD (`MpegPs`) is excluded (§2.6). Never called on a unit left as ciphertext.
pub(crate) fn clear_copy_permission_indicator(unit: &mut [u8], format: ContentFormat) {
    if format == ContentFormat::BdTs {
        ts::mark_clear(unit);
    }
}

/// Was `unit` cut on its file's unit grid? See [`on_grid`](::aacs::content::on_grid); `MpegPs`
/// (seed layout unverified) always passes. A damaged seed fails it too: either way the unit
/// opens under no key and readers blank it (`decrypt::blank_damaged_units`); it is never E7013.
pub(crate) fn aacs_unit_on_grid(unit: &[u8], format: ContentFormat) -> bool {
    format != ContentFormat::BdTs || ts::on_grid(unit)
}

/// True when an aligned unit is flagged encrypted AND still looks scrambled
/// (structure not yet restored) — genuine encrypted content NOT yet decrypted.
///
/// Composes [`aacs_unit_encrypted`] (the authoritative flag) with an IDEMPOTENT "structure
/// restored?" check, so callers that may run twice over the same buffer (re-decrypt, sampling,
/// diagnosis) get a stable answer. A unit freemkv decrypted has its flag CLEARED (KS-5 `[BD]`
/// §3.10.2: "00₂ if the data is not encrypted"; KU design §5.4), so it reads clear here; a
/// unit left as ciphertext keeps it. Only meaningful at the clip-FILE-anchored boundary.
pub fn aacs_unit_needs_decrypt(unit: &[u8], format: ContentFormat) -> bool {
    // "Still needs key" = flagged encrypted AND not structurally clean per the
    // ONE definition, [`is_clean`]'s min(E,4) proof floor. Never a second threshold:
    // the old >50% majority false-flagged bad-but-opened units, causing re-sample storms.
    aacs_unit_encrypted(unit, format) && !is_clean(unit, format)
}

/// Structural "did a key open this content unit?" — the pure, NO-CRYPTO signal
/// for key SELECTION (pick the right key among multiple on a multi-CPS disc) and
/// read VERIFY: the plaintext must look like valid content for the disc's container.
/// BD/UHD/FMTS are Transport Stream ([`is_clean`](::aacs::content::is_clean)); HD-DVD `.evo`
/// is Program Stream (`is_clean_ps`). NOT a decryption verdict: a correct key
/// can decrypt structurally-broken content, which is the muxer's concern.
pub fn is_clean(unit: &[u8], format: ContentFormat) -> bool {
    match format {
        ContentFormat::BdTs => ts::is_clean(unit),
        ContentFormat::MpegPs | ContentFormat::DvdPs => is_clean_ps(unit),
        _ => false,
    }
}

// The Program-Stream arm of [`is_clean`] (HD-DVD `.evo`): no pack still flagged scrambled and
// none failing its payload check past the clear head (`hddvd::payload_check`). The pack start
// code proves nothing: an encrypted pack keeps it in its clear 128-byte head (`[HD]` §4.3.2).
fn is_clean_ps(unit: &[u8]) -> bool {
    !any_pack_scrambled(unit)
        && unit
            .as_chunks::<SECTOR_BYTES>()
            .0
            .iter()
            .all(|p| p[..4] == crate::css::PACK_START && payload_check(p) != Some(false))
}

/// Does `unit_key` open this encrypted BD-TS aligned `unit`? One bit, never plaintext.
/// `true` only for a whole 6144-byte unit flagged encrypted whose plaintext would carry at
/// least 4 content packets with their sync byte, whatever the others hold.
/// Anything else proves nothing and is `false` (other formats, short or clear units, too
/// little content). A wrong key passes about once in 10^5 units: confirm on several units.
///
/// Behind the `keyproof` feature so the default public API still cannot decrypt AACS: a
/// key oracle, not a decryptor (KU §2.2; see `keys::public_api_cannot_decrypt_aacs`).
#[cfg(feature = "keyproof")]
pub fn unit_key_opens(unit: &[u8], unit_key: &[u8; 16], format: ContentFormat) -> bool {
    format == ContentFormat::BdTs && ts::ts_key_proven(unit, unit_key)
}

/// Decrypt one unit under a key used once; see [`UnitCipher`] for several.
pub(crate) fn decrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) {
    UnitCipher::new(unit_key).decrypt(unit);
}

#[cfg(test)]
#[path = "content_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "content_spec_guards_tests.rs"]
mod spec_guards;
