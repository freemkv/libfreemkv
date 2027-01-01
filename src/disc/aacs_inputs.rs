//! Reads a disc's AACS key-input files from an image, a folder or a drive.

use super::{Disc, ScanReads, encrypt};
use crate::consts::SECTOR_BYTES;
use crate::drive::Drive;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::udf;

impl Disc {
    // Reads a disc's AACS key-input files from an image or a folder.
    pub(crate) fn read_aacs_inputs_from_reader(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
    ) -> Result<(Vec<u8>, Vec<u8>, u8)> {
        let mut reads = ScanReads::new(reader);
        let inputs = Self::read_key_files(&mut reads, udf_fs);
        reads.verdict(inputs)
    }

    // (Unit_Key_RO.inf, MKB) raw bytes and the AACS major version, for images and drives alike.
    fn read_key_files(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
    ) -> Result<(Vec<u8>, Vec<u8>, u8)> {
        let inf = crate::aacs::read_first(
            &crate::aacs::role_paths(udf_fs, crate::aacs::AacsRole::UnitKey),
            |p| udf_fs.read_file(reader, p),
        )?;
        let mkb = encrypt::mkb_or_empty(reader, udf_fs)?;
        let version = Self::read_aacs_version(reader, udf_fs, &mkb)?;
        Ok((inf, mkb, version))
    }

    // AACS major version driving the Unit_Key_RO.inf parse stride: the content certificate,
    // then the MKB type, then index.bdmv, as the scan's capture takes it. `Err` for a Stop or a
    // dead bus.
    fn read_aacs_version(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        mkb: &[u8],
    ) -> Result<u8> {
        let cert = crate::aacs::read_first(
            &crate::aacs::role_paths(udf_fs, crate::aacs::AacsRole::ContentCert),
            |p| udf_fs.read_file(reader, p),
        );
        let cert = match cert {
            Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return Err(e),
            cert => cert.ok(),
        };
        let cert_major = cert
            .as_deref()
            .and_then(crate::aacs::inf::parse_content_cert)
            .map(|c| c.version.major());
        if cert_major.is_none() {
            tracing::warn!(
                target: "freemkv::disc",
                phase = "scan_aacs_version",
                "no readable AACS content certificate; Unit_Key_RO stride from the MKB type \
                 or index.bdmv"
            );
        }
        encrypt::stride_version(udf_fs, reader, cert_major, mkb)
    }

    /// Reads the AACS MKB's real record stream — NOT its ~128 MiB zero padding. Reads a bounded
    /// prefix (4 MiB holds a real MKB, ~4 MB on a UHD) and walks the record headers: a stream
    /// the prefix cuts is re-read with room for the record it cuts, never returned short. Also
    /// avoids the read_file MAX_FILE_BYTES cap.
    pub(super) fn read_mkb_content(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
    ) -> Result<Vec<u8>> {
        const START_BYTES: usize = 4 * 1024 * 1024;
        const MAX_BYTES: usize = 64 * 1024 * 1024;
        let mut want = START_BYTES;
        loop {
            let buf = crate::aacs::read_first(
                &crate::aacs::role_paths(udf_fs, crate::aacs::AacsRole::Mkb),
                |p| udf_fs.read_file_prefix(reader, p, want),
            )?;
            // Done when the walk ended inside `buf`, `buf` is the whole file, or the cap is
            // reached. A first record that frames nothing ends it too: more bytes do not
            // change its header.
            let need = crate::aacs::mkb::mkb_prefix_end(&buf).err();
            let Some(need) = need.filter(|_| buf.len() >= want && want < MAX_BYTES) else {
                // The prefix buffer is sized for the padded file; release the unused capacity.
                let mut mkb = crate::aacs::mkb::trim_mkb(buf);
                mkb.shrink_to_fit();
                return Ok(mkb);
            };
            want = (want * 2).max(need).min(MAX_BYTES);
        }
    }

    /// Read a disc's AACS key-input files from an ISO image: returns
    /// `(Unit_Key_RO.inf, MKB, aacs_major_version)`. For callers that resolve a
    /// Unit Key out-of-band: the key reaches a read only through
    /// [`KeyRing`](crate::keys::KeyRing). libfreemkv never makes a network call.
    /// The MKB is empty when the disc has none or it cannot be read.
    pub fn read_aacs_inputs(iso_path: &std::path::Path) -> Result<(Vec<u8>, Vec<u8>, u8)> {
        // Preserve the underlying open error (E5000) instead of collapsing
        // ENOENT/EPERM into `Error::AacsNoKeys` (E7000): a missing ISO is an
        // I/O fault, not a key-resolution failure, and `.code()` callers must differ.
        let mut reader = crate::io::file_sector_source::FileSectorSource::open(iso_path)?;
        let udf_fs = udf::read_filesystem(&mut reader)?;
        Self::read_aacs_inputs_from_reader(&mut reader, &udf_fs)
    }

    /// Same as [`Disc::read_aacs_inputs`] but over an extracted disc FOLDER.
    ///
    /// `dirimage` builds a UDF volume over the folder, so the files are read exactly as from an ISO.
    pub fn read_aacs_inputs_from_dir(dir: &std::path::Path) -> Result<(Vec<u8>, Vec<u8>, u8)> {
        let mut reader = crate::dirimage::DirImage::open(dir)?;
        let udf_fs = udf::read_filesystem(&mut reader)?;
        Self::read_aacs_inputs_from_reader(&mut reader, &udf_fs)
    }

    /// Same as [`Disc::read_aacs_inputs`] but reads from a live drive. The
    /// out-of-band Unit Key path fetches the disc's key files from the drive,
    /// resolves a key from them however it likes, through
    /// [`KeyRing`](crate::keys::KeyRing). These files are plaintext UDF metadata — no
    /// AACS handshake or keys are required to read them.
    pub fn read_aacs_inputs_from_drive(drive: &mut Drive) -> Result<(Vec<u8>, Vec<u8>, u8)> {
        // The wired key may be another disc's, and key files are never bus-encrypted.
        let wired = drive.take_bus_stage();
        let inputs = Self::key_inputs_live(drive);
        drive.restore_bus_stage(wired);
        inputs
    }

    fn key_inputs_live(drive: &mut Drive) -> Result<(Vec<u8>, Vec<u8>, u8)> {
        let capacity = Self::anchor_capacity(drive)?;
        let (mut reader, udf_fs) = Self::open_udf(drive, capacity)?;
        let mut reads = ScanReads::buffered(&mut reader);
        let inputs = Self::read_key_files(&mut reads, &udf_fs);
        reads.verdict(inputs)
    }

    // The size a mount needs to find a backup anchor; 0, with no READ CAPACITY, when sector 256
    // holds the anchor. `Err` for a Stop, or a drive that is dead at sector 256. Asked once: a
    // drive that does not tell its size is mounted without it, and the mount reports a dead one.
    fn anchor_capacity(drive: &mut Drive) -> Result<u32> {
        let mut sector = [0u8; SECTOR_BYTES];
        let mut reads = ScanReads::new(drive);
        let got = reads.read_sectors(crate::udf::ANCHOR_LBA, 1, &mut sector, true);
        match reads.verdict(got) {
            Err(e) if crate::whole_disc::fatal(&e) => return Err(e),
            Ok(n) if n >= sector.len() && crate::udf::has_anchor_tag(&sector) => return Ok(0),
            _ => {}
        }
        match Self::read_capacity(drive) {
            Err(Error::Halted) => Err(Error::Halted),
            got => Ok(got.unwrap_or(0)),
        }
    }
}
