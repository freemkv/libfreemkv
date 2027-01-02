//! Fast disc identification, and the disc-format decision it shares with the scan.

use super::{Disc, DiscFormat, DiscId, DiscTitle, ScanReads, Stream, aacs_present, hddvd};
use crate::drive::Drive;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::udf;

impl Disc {
    /// Fast disc identification — reads only UDF metadata for name and format.
    /// No AACS handshake, no playlist parsing, no CLPI, no labels.
    /// Typically completes in 2-3 seconds on USB drives.
    pub fn identify(session: &mut Drive) -> Result<DiscId> {
        // The wired key may be another disc's; a rip of the scanned disc may still follow.
        let mut wired = session.take_bus_stage();
        let id = Self::identify_live(session);
        if id.is_ok() {
            // The caller now knows which disc is in.
            wired.3 = None;
        }
        session.restore_bus_stage(wired);
        id
    }

    fn identify_live(session: &mut Drive) -> Result<DiscId> {
        let (capacity, mut buffered, udf_fs) = Self::read_udf(session)?;

        let mut reads = ScanReads::buffered(&mut buffered);
        let read = Self::identify_files(&mut reads, &udf_fs, capacity);
        let (meta_title, format, encrypted) = reads.verdict(read)?;
        let layers = format.layers(capacity);

        Ok(DiscId {
            volume_id: udf_fs.volume_id,
            meta_title,
            format,
            capacity_sectors: capacity,
            encrypted,
            layers,
        })
    }

    // What `identify` reads past the filesystem: disc name, format, whether it is encrypted.
    pub(super) fn identify_files(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        capacity: u32,
    ) -> Result<(Option<String>, DiscFormat, bool)> {
        let meta_title = Self::read_meta_title(reader, udf_fs);
        // The full scan's detector, with no titles to go by: the MKB decides BD, UHD or FMTS,
        // and a BD tree with no readable MKB is BluRay here even when the full scan finds UHD
        // titles.
        let format = Self::detect_disc_format(reader, udf_fs, &[])?;
        let encrypted = format != DiscFormat::Dvd
            && aacs_present(reader, udf_fs, None)?
            && (format != DiscFormat::HdDvd
                || hddvd::hddvd_content_scrambled(reader, udf_fs, capacity)? != Some(false));
        Ok((meta_title, format, encrypted))
    }

    // The disc format, from tree (HD-DVD/DVD are tree-level peers) and AACS
    // MKB generation (within BDMV/, the MKB Type record decides BD/UHD/FMTS).
    // Unencrypted/MKB-less BD falls back to resolution, never below BluRay. `Err`: Stop, dead bus.
    pub(super) fn detect_disc_format(
        reader: &mut dyn SectorSource,
        udf_fs: &crate::udf::UdfFs,
        titles: &[DiscTitle],
    ) -> Result<DiscFormat> {
        use crate::aacs::mkb::{AacsVersion, mkb_type};
        // Tree priority MUST match the title-scan dispatch (BDMV → HVDVD_TS →
        // VIDEO_TS): otherwise a disc carrying two trees would be classified as
        // one format but enumerated as another (e.g. BD titles tagged HdDvd).
        if udf_fs.find_dir("/BDMV").is_some() {
            // Only the Type-and-Version record (first record) is needed.
            let mkb_paths = crate::aacs::role_paths(udf_fs, crate::aacs::AacsRole::Mkb);
            match crate::aacs::read_first(&mkb_paths, |p| {
                Ok(udf_fs.read_file_prefix(reader, p, 64)?)
            }) {
                Ok(mkb) => match mkb_type(&mkb).map(|t| t.generation()) {
                    Some(AacsVersion::V21) => return Ok(DiscFormat::Fmts),
                    Some(AacsVersion::V20) => return Ok(DiscFormat::Uhd),
                    Some(AacsVersion::V10) => return Ok(DiscFormat::BluRay),
                    None => {}
                },
                // No MKB at all is an unencrypted disc, not a fault.
                Err(Error::AacsNoKeys) => {}
                Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return Err(e),
                Err(e) => tracing::warn!(
                    target: "freemkv::scan",
                    error_code = e.code(),
                    "MKB prefix unreadable; classifying the disc by resolution"
                ),
            }
            // Unencrypted/unreadable MKB: refine by resolution, but a BD-tree disc
            // is never below Blu-ray — `detect_format` can return Dvd for an SD
            // bonus title, which must not mis-tag a BDMV disc (mis-sizes the ECC sweep).
            return Ok(match Self::detect_format(titles) {
                DiscFormat::Uhd => DiscFormat::Uhd,
                _ => DiscFormat::BluRay,
            });
        }
        if udf_fs.find_dir("/HVDVD_TS").is_some() {
            return Ok(DiscFormat::HdDvd);
        }
        if udf_fs.find_dir("/VIDEO_TS").is_some() {
            return Ok(DiscFormat::Dvd);
        }
        Ok(DiscFormat::Unknown)
    }

    pub(super) fn detect_format(titles: &[DiscTitle]) -> DiscFormat {
        for title in titles.iter().take(3) {
            for stream in &title.streams {
                if let Stream::Video(v) = stream {
                    if v.resolution.is_uhd() {
                        return DiscFormat::Uhd;
                    }
                    if v.resolution.is_hd() {
                        return DiscFormat::BluRay;
                    }
                    if v.resolution.is_sd() {
                        return DiscFormat::Dvd;
                    }
                }
            }
        }
        DiscFormat::Unknown
    }
}
