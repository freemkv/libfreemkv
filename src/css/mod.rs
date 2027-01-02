//! CSS (Content Scramble System) — DVD disc encryption.
//!
//! CSS uses a weak 40-bit LFSR stream cipher (broken since 1999).
//!
//! The title key is recovered keylessly: the crack scan recovers it
//! directly from the scrambled data (see the [`keyless`] module), needing no
//! player keys, disc-key recovery, or external key file. Sectors are then
//! decrypted with [`descramble_sector`].

#[cfg(test)]
pub(crate) use ::css::test_util::{
    CRACK_SCANS, checkable_sectors, crackable_sector, dvd_pack_header,
    false_positive_scrambled_pack,
};
pub(crate) use ::css::{
    CRACK_BATCH_SECTORS, CrackOutcome, DiscKeys, MAX_TRIES, PACK_START, Scan, Search, crack_buffer,
    descramble_checked, scrambled_at, spans_from, verify,
};
pub use ::css::{CssState, is_scrambled_pack, keyless, lfsr};

use crate::decrypt::DecryptKeys;
use crate::disc::{ContentFormat, Extent};
use crate::error::{Error, is_halt};
use crate::halt::Halt;
use crate::progress::Heartbeat;
use crate::sector::{SectorSource, for_crates};
use std::io;

// The reader of a key search. A long one over a damaged disc stays visible in the log: it beats
// `freemkv::heartbeat` ("css_crack").
struct Searching<'a> {
    source: &'a mut dyn SectorSource,
    beat: Heartbeat,
    read: u64,
    budget: u64,
}

impl<'a> Searching<'a> {
    fn new(source: &'a mut dyn SectorSource, budget: u32) -> Self {
        Self {
            source,
            beat: Heartbeat::new("css_crack"),
            read: 0,
            budget: u64::from(budget),
        }
    }
}

impl ::udf::SectorRead for Searching<'_> {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> io::Result<usize> {
        if self.beat.tick(self.read, self.budget) {
            tracing::debug!(
                target: "freemkv::heartbeat",
                phase = "css_crack",
                tried = self.read,
                lba,
                "scanning"
            );
        }
        self.read += (buf.len() / crate::consts::SECTOR_BYTES) as u64;
        for_crates::read(self.source, lba, buf, retry)
    }

    fn capacity_sectors(&self) -> u32 {
        SectorSource::capacity_sectors(&*self.source)
    }

    fn fault(&self, error: &io::Error) -> ::udf::Fault {
        for_crates::fault(self.source, error)
    }
}

/// `extents` as the crate takes them: first sector and count.
pub(crate) fn spans(extents: &[Extent]) -> Vec<(u32, u32)> {
    let span = |e: &Extent| (e.start_lba, e.sector_count);
    extents.iter().map(span).collect()
}

/// [`::css::crack_key_scan`] over `extents`. A read that returned `Halted` is a stop too.
pub(crate) fn crack_key_scan(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&Halt>,
    budget: u32,
) -> Scan {
    let mut reader = Searching::new(reader, budget);
    let spans = spans(extents);
    let stop = || halt.is_some_and(Halt::is_cancelled);
    let mut scan = ::css::crack_key_scan(&mut reader, &spans, batch_sectors, Some(&stop), budget);
    if matches!(&scan.outcome, CrackOutcome::Unreadable(e) if is_halt(e)) {
        scan.outcome = CrackOutcome::Halted;
    }
    scan
}

/// [`::css::crack_rest`] over a source of this crate.
pub(crate) fn crack_rest(
    reader: &mut dyn SectorSource,
    spans: &[(u32, u32)],
    batch_sectors: u16,
    halt: Option<&Halt>,
) -> ::css::Result<Search> {
    let mut reader = Searching::new(reader, MAX_TRIES);
    let stop = || halt.is_some_and(Halt::is_cancelled);
    ::css::crack_rest(&mut reader, spans, batch_sectors, Some(&stop))
}

/// The title keys of a whole DVD, from its own sectors.
pub(crate) fn disc_keys(
    fs: &::udf::UdfFs,
    reader: &mut dyn SectorSource,
    halt: Option<&Halt>,
) -> crate::error::Result<DiscKeys> {
    // How much it reads in all is not known: 0.
    let mut reader = Searching::new(reader, 0);
    let stop = || halt.is_some_and(Halt::is_cancelled);
    Ok(DiscKeys::new(fs, &mut reader, Some(&stop))?)
}

// A DVD title's key when the caller supplied none: [`crack_title_key`] over its extents. A
// scrambled-but-uncrackable title is a hard, skippable per-title CssKeyMissing (another VTS may
// still crack).
pub(crate) fn resolve_dvd_title_key(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    keys: &mut DecryptKeys,
    batch_sectors: u16,
    format: ContentFormat,
    raw: bool,
    halt: Option<&Halt>,
) -> io::Result<()> {
    // `--raw` = deliberate ciphertext passthrough: never crack or descramble, and
    // never hard-fail on scrambled-uncrackable. Caller hands us `None` on
    // purpose; without this guard we'd silently DECRYPT or abort a raw mux.
    if raw {
        return Ok(());
    }
    // CSS is DVD-Video's alone: an HD DVD `.evo` or a plain program stream is never cracked.
    if matches!(keys, DecryptKeys::None) && format == ContentFormat::DvdPs {
        *keys = crack_title_key(reader, extents, batch_sectors, halt)?;
    }
    Ok(())
}

// The title path's crack (disc, image, loose PS file): the keys, or `None` for clear content.
// Whole-disc keying, the image scan and the forced-subtitle probe judge a `CrackOutcome`
// themselves. `halt` lets a Stop interrupt a long scan.
pub(crate) fn crack_title_key(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&Halt>,
) -> io::Result<DecryptKeys> {
    let scan = crack_key_scan(reader, extents, batch_sectors, halt, MAX_TRIES);
    let uncracked = scan.outcome.is_scrambled_uncracked();
    if scan.lost
        && !scan.locked
        && uncracked
        && let Some(e) = scan.read_err
    {
        tracing::warn!(target: "freemkv::css", error_code = Error::from(e).code(), "css: no key found, but most of the sectors tried could not be read: the title is damaged, not empty");
    }
    match scan.outcome {
        CrackOutcome::Cracked(state) => Ok(DecryptKeys::Css {
            title_key: state.title_key,
        }),
        CrackOutcome::ScrambledUncracked => Err(Error::CssKeyMissing.into()),
        CrackOutcome::Unreadable(e) => Err(e),
        // A cancelled crack is a TRUNCATED scan, not a verdict.
        CrackOutcome::Halted => Err(Error::Halted.into()),
        CrackOutcome::Unencrypted => Ok(DecryptKeys::None),
    }
}

/// Descramble a single CSS-encrypted sector in place.
///
/// A no-op unless the sector is a scrambled MPEG-2 PS PACK ([`is_scrambled_pack`]): byte 0x14
/// alone is unreliable outside a pack. Making the guard part of the function, rather than
/// something each caller must remember, is what keeps the safe path the easy one.
pub fn descramble_sector(state: &CssState, sector: &mut [u8]) {
    ::css::descramble_sector(&state.title_key, sector);
}

#[cfg(test)]
mod disc_tests;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
