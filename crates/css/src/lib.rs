#![doc = include_str!("../README.md")]

mod disc;
mod error;
#[doc(hidden)]
pub mod keyless;
#[doc(hidden)]
pub mod lfsr;
pub mod login;
mod scan;
mod tables;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
mod title;
pub mod verify;

pub use disc::{CRACK_BATCH_SECTORS, DiscKeys};
pub use error::{Error, Result};
#[doc(hidden)]
pub use scan::spans_from;
pub use scan::{CrackOutcome, CssState, MAX_TRIES, Scan, Search, crack_key_scan, crack_rest};
pub use title::{TitleKey, title_key_at};

/// The length of a DVD sector, which holds one pack.
pub const SECTOR_LEN: usize = 2048;

/// The 4-byte MPEG-2 Program Stream pack-start code (`00 00 01 BA`) every DVD
/// video sector opens with. CSS leaves the clear header (`0x00..0x80`)
/// untouched, so this signature survives scrambling.
pub const PACK_START: [u8; 4] = [0x00, 0x00, 0x01, 0xBA];

/// Check if a sector is a CSS-scrambled pack: a 13818-1 pack whose first PES header (past any
/// pack stuffing and packets with no PES header: system header, map, padding, nav) is MPEG-2
/// and carries scramble bits. The one test the crack scan and every descramble share, disc and
/// file alike. An IFO/UDF sector, an 11172-1 pack and an MPEG-1 PES are never scrambled.
#[inline]
pub fn is_scrambled_pack(sector: &[u8]) -> bool {
    scrambled_at(sector).is_some()
}

/// Whether stream id `sid` has the optional PES header with its flags byte. MS-31: "if (stream_id
/// != program_stream_map && stream_id != padding_stream && stream_id != private_stream_2 &&
/// stream_id != ECM && stream_id != EMM && …". 0xBB, the system header, is no PES packet.
fn has_pes_header(sid: u8) -> bool {
    matches!(sid, 0xBD..=0xFE) && !matches!(sid, 0xBE | 0xBF | 0xF0 | 0xF1 | 0xF2 | 0xF8)
}

/// Where a 13818-1 pack's first PES header flags byte sits, `Some` only when that PES is
/// scrambled: the ONE CSS pack test, disc and file alike. Leading packets with no PES header (a
/// system header, a map, padding) are walked by their length; only the first PES is judged.
#[inline]
pub fn scrambled_at(sector: &[u8]) -> Option<usize> {
    if sector.len() < 2048 || sector[..4] != PACK_START || sector[4] >> 6 != 0b01 {
        return None;
    }
    let mut p = 0x0E + usize::from(sector[0x0D] & 0x07);
    loop {
        let h = sector.get(p..p + 7)?;
        if h[..3] != [0, 0, 1] {
            return None;
        }
        match h[3] {
            // MS-31: only these have `'10'` and PES_scrambling_control after the length.
            sid if has_pes_header(sid) => {
                let at = p + 6;
                // CSS leaves bytes before 0x80 clear; a header past them cannot be read.
                return (at < keyless::ENCRYPTED_START
                    && h[6] >> 6 == 0b10
                    && (h[6] >> 4) & 0x03 != 0)
                    .then_some(at);
            }
            0xBB..=0xFF => p += 6 + usize::from(u16::from_be_bytes([h[4], h[5]])),
            _ => return None,
        }
    }
}

// Run `f` on `sector` with its flags byte `at` presented at 0x14, where the LFSR and the
// keyless crack read it; both bytes are put back after.
fn with_flags_at_0x14<T>(sector: &mut [u8], at: usize, f: impl FnOnce(&mut [u8]) -> T) -> T {
    if at == 0x14 {
        return f(sector);
    }
    let b14 = sector[0x14];
    sector[0x14] = sector[at];
    let out = f(sector);
    sector[at] = sector[0x14];
    sector[0x14] = b14;
    out
}

/// Recovers the title key from one scrambled pack, without any player key. `None` when the pack is
/// clear or holds no plaintext that can be foreseen: try another pack.
pub fn crack_title_key(sector: &[u8]) -> Option<[u8; 5]> {
    crack_pack_at(sector, scrambled_at(sector)?)
}

/// The title key of one scrambled pack whose flags sit at `at`, when its crib cracks it.
#[doc(hidden)]
pub fn crack_pack_at(sect: &[u8], at: usize) -> Option<[u8; 5]> {
    #[cfg(any(test, feature = "test-util"))]
    test_util::CRIB_SEARCHES.with(|n| n.set(n.get() + 1));
    // A stuffed pack's flags sit past 0x14; a DVD-Video pack's never do.
    if at == 0x14 {
        keyless::crack_title_key(sect)
    } else {
        let mut copy = sect.to_vec();
        with_flags_at_0x14(&mut copy, at, |c| keyless::crack_title_key(c))
    }
}

/// The scramble state of `buf`'s 2048-byte sectors: `None` when none is a scrambled pack,
/// else the first title key any scrambled pack's crib cracks (`Some(None)`: none cracked).
pub fn crack_buffer(buf: &[u8]) -> Option<Option<[u8; 5]>> {
    let mut scrambled = false;
    for sect in buf.as_chunks::<2048>().0 {
        if let Some(at) = scrambled_at(sect) {
            scrambled = true;
            if let Some(key) = crack_pack_at(sect, at) {
                return Some(Some(key));
            }
        }
    }
    scrambled.then_some(None)
}

/// Descrambles one pack in place with its title key and clears its scrambling flag.
///
/// A no-op unless the sector is a scrambled MPEG-2 PS PACK ([`is_scrambled_pack`]): byte 0x14
/// alone is unreliable outside a pack. Making the guard part of the function, rather than
/// something each caller must remember, is what keeps the safe path the easy one.
pub fn descramble_sector(title_key: &[u8; 5], sector: &mut [u8]) {
    let Some(at) = scrambled_at(sector) else {
        return;
    };
    with_flags_at_0x14(sector, at, |s| lfsr::descramble_sector(title_key, s));
}

// How many mismatches a failed re-crack's "false positive" verdict covers before the next retry —
// bounded so a genuine key change right after a false-positive run is still picked up.
// A buffer that ends in between tries its last and first open mismatch once more.
const RECRACK_RETRY_EVERY: u32 = 16;

/// Descrambles many packs in place, re-cracking the title key on a VOB region boundary.
/// `title_key` is a CACHE of the last crack: validated against the clear-header crib on every
/// scrambled sector and re-cracked on a miss. A crib-less sector rides the cached key.
pub fn descramble_region(buf: &mut [u8], title_key: &mut [u8; 5]) {
    // Consecutive crib mismatches since the last re-crack attempt (0 = none
    // pending). Reset by a validated cache hit; a fresh run always attempts
    // on its first mismatch, then at most once every RECRACK_RETRY_EVERY.
    let mut mismatches_since_attempt: u32 = 0;
    // Packs left for the end, each with its flags offset and the key it gets.
    let mut later: Vec<Option<(u8, [u8; 5])>> = Vec::new();
    // Those of them whose crib the cached key missed, since a key was last proven.
    let mut unproven: Vec<(usize, [u8; 10])> = Vec::new();
    // The pack test, NOT raw byte 0x14: this sees arbitrary regions (IFO/UDF/ISO 9660).
    // Measured: an IFO misread by 0x14 alone was destroyed, dropping titles 38→10.
    for i in 0..buf.len() / 2048 {
        let chunk = &mut buf[i * 2048..(i + 1) * 2048];
        let Some(at) = scrambled_at(chunk) else {
            continue;
        };
        // A crib-less pack waits while the key in force at its place is in doubt.
        let wait = !unproven.is_empty();
        let step = with_flags_at_0x14(chunk, at, |chunk| match keyless::attack_crib(chunk) {
            None if wait => Step::Waits,
            None => {
                lfsr::descramble_sector(title_key, chunk);
                Step::Done
            }
            Some(crib) => descramble_cribbed(chunk, crib, title_key, &mut mismatches_since_attempt),
        });
        if matches!(step, Step::Waits | Step::Unproven(_)) {
            later.resize(i + 1, None);
            later[i] = Some((at as u8, *title_key));
        }
        match step {
            Step::Unproven(crib) => unproven.push((i, crib)),
            Step::Proven => unproven.clear(),
            Step::Fresh => rekey(buf, &mut later, &mut unproven, title_key),
            Step::Done | Step::Waits => {}
        }
    }
    // The buffer ends with packs the cached key missed: one of them may still give the new key.
    let ends = [unproven.last(), unproven.first()].map(|u| u.map(|&(i, _)| i));
    for i in ends.into_iter().flatten().take(unproven.len().min(2)) {
        let Some(&Some((at, _))) = later.get(i) else {
            continue;
        };
        #[cfg(any(test, feature = "test-util"))]
        test_util::RECRACK_ATTEMPTS.with(|c| c.set(c.get() + 1));
        if let Some(fresh) = crack_pack_at(&buf[i * 2048..(i + 1) * 2048], usize::from(at)) {
            *title_key = fresh;
            rekey(buf, &mut later, &mut unproven, title_key);
            break;
        }
    }
    if !unproven.is_empty() {
        tracing::debug!(target: "css", packs = unproven.len(), "css: packs the key does not fit yield no other; descrambled with it");
    }
    for (chunk, slot) in buf.as_chunks_mut::<2048>().0.iter_mut().zip(&later) {
        if let Some((at, key)) = slot {
            with_flags_at_0x14(chunk, usize::from(*at), |s| lfsr::descramble_sector(key, s));
        }
    }
}

// Gives the packs left scrambled since the key was last proven the `fresh` one, from the first
// whose crib it opens. A later one whose crib it misses keeps the old key: a false crib.
fn rekey(
    buf: &[u8],
    later: &mut [Option<(u8, [u8; 5])>],
    unproven: &mut Vec<(usize, [u8; 10])>,
    fresh: &[u8; 5],
) {
    let mut from = None;
    let mut missed = Vec::new();
    for (i, crib) in unproven.drain(..) {
        let Some((at, _)) = later[i] else { continue };
        let mut copy = [0u8; 2048];
        copy.copy_from_slice(&buf[i * 2048..(i + 1) * 2048]);
        with_flags_at_0x14(&mut copy, usize::from(at), |s| {
            lfsr::descramble_sector(fresh, s)
        });
        if copy[verify::CRIB_WINDOW] == crib {
            from.get_or_insert(i);
        } else {
            missed.push(i);
        }
    }
    let Some(from) = from else { return };
    for (i, slot) in later.iter_mut().enumerate().skip(from) {
        if let Some((_, key)) = slot
            && missed.binary_search(&i).is_err()
        {
            *key = *fresh;
        }
    }
}

/// [`descramble_region`], then judged: how many packs a check shows the key did not open. They
/// are zero-filled. A pack that was plain under stray scramble bits is put back, uncounted. One
/// no check applies to stays descrambled.
pub fn descramble_checked(buf: &mut [u8], title_key: &mut [u8; 5]) -> u64 {
    // The packs a check applies to as read: index, flags offset, whether plain already, bytes.
    let mut judged: Vec<(usize, usize, bool, [u8; 2048])> = Vec::new();
    for (i, pack) in buf.as_chunks::<2048>().0.iter().enumerate() {
        if let Some(at) = scrambled_at(pack)
            && let Some(plain) = verify::placed(pack, at)
        {
            judged.push((i, at, plain, *pack));
        }
    }
    let held = *title_key;
    descramble_region(buf, title_key);
    let now = *title_key;
    let mut sealed = 0;
    for (i, at, plain, raw) in &judged {
        let pack = &mut buf.as_chunks_mut::<2048>().0[*i];
        if verify::placed(pack, *at) != Some(false) {
            continue;
        }
        if *plain {
            *pack = *raw;
        } else if !verify::plain_all_the_same(pack, raw, *at) {
            // The key may have changed further on in the buffer: the new one may open it.
            let mut again = *raw;
            if now != held {
                with_flags_at_0x14(&mut again, *at, |s| lfsr::descramble_sector(&now, s));
            }
            if now != held && verify::placed(&again, *at) == Some(true) {
                *pack = again;
            } else {
                *pack = [0; 2048];
                sealed += 1;
            }
        }
    }
    sealed
}

// What one scrambled pack told `descramble_region`.
enum Step {
    /// Descrambled; it says nothing new about the key.
    Done,
    /// The cached key opened its crib.
    Proven,
    /// Crib-less: left scrambled until the key at its place is settled.
    Waits,
    /// The cached key missed its crib (given here) between two re-cracks: left scrambled.
    Unproven([u8; 10]),
    /// Its own crack gave a new key.
    Fresh,
}

// One scrambled pack (flags at 0x14) with a crib, validated against it and re-cracked on a miss.
fn descramble_cribbed(
    chunk: &mut [u8],
    crib: [u8; 10],
    title_key: &mut [u8; 5],
    mismatches_since_attempt: &mut u32,
) -> Step {
    // Snapshot the ciphertext (chunk is exactly 2048 here) to restore it for a re-crack.
    let mut original = [0u8; 2048];
    original.copy_from_slice(chunk);
    lfsr::descramble_sector(title_key, chunk);
    if chunk[verify::CRIB_WINDOW] == crib[..] {
        *mismatches_since_attempt = 0; // validated: cached key still matches
        return Step::Proven;
    }
    *mismatches_since_attempt += 1;
    if *mismatches_since_attempt % RECRACK_RETRY_EVERY != 1 {
        // Within a suppressed run, not yet due for its periodic retry: a retry further
        // on may show the key changed here.
        chunk.copy_from_slice(&original);
        return Step::Unproven(crib);
    }
    // Due for an attempt: either the first mismatch of a run, or a
    // periodic retry into an ongoing one. Restore the ciphertext and
    // crack this sector's own key.
    chunk.copy_from_slice(&original);
    #[cfg(any(test, feature = "test-util"))]
    test_util::RECRACK_ATTEMPTS.with(|c| c.set(c.get() + 1));
    match keyless::crack_title_key(chunk) {
        Some(fresh) => {
            *title_key = fresh;
            lfsr::descramble_sector(title_key, chunk);
            *mismatches_since_attempt = 0;
            Step::Fresh
        }
        None => {
            // Re-crack found nothing; descramble with the CACHED key
            // anyway — mismatch+failure signals a crib false positive,
            // not a stale key (`DecryptFailed` here made discs unrippable).
            lfsr::descramble_sector(title_key, chunk);
            Step::Done
        }
    }
}

#[cfg(test)]
#[path = "../../../src/testlog.rs"]
mod testlog;

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
