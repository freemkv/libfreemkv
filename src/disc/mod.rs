//! Disc structure -- scan titles, streams, and sector ranges from a DVD, Blu-ray, UHD or HD DVD.
//!
//! This is the high-level API for disc content. The CLI calls this,
//! never parses IFO/MPLS/CLPI/XPL/UDF directly.
//!
//! Usage:
//!   let disc = Disc::scan(&mut drive, &ScanOptions::default())?;
//!   for title in &disc.titles { ... }
//!   for stream in &title.streams { ... }

mod aacs_inputs;
mod aacs_present;
#[cfg(test)]
use aacs_present::aacs_hidden_content;
use aacs_present::aacs_present;
mod accessors;
mod batch;
pub(crate) use batch::DEFAULT_BATCH_SECTORS_OPTICAL;
pub use batch::{detect_max_batch_sectors};
#[cfg(test)]
use batch::{MAX_BATCH_SECTORS, sysfs_batch_probe_supported};
mod bluray;
pub(crate) use bluray::MPLS_TICKS_PER_SEC;
mod dvd;
pub(crate) use dvd::{is_nav_pack, nav_pack_lbn};
pub(crate) mod dvd_audio_probe;
pub(crate) mod dvd_forced_probe;
mod encrypt;
pub(crate) use encrypt::handshake_class_error;
mod extract;
mod format;
mod hddvd;
pub(crate) use hddvd::playlist_name as hddvd_playlist_name;
mod identify;
mod layer_map;
pub use layer_map::{LayerMap, TrackPath, imgburn_dvd_descriptor};
#[allow(unused_imports)]
pub(crate) use layer_map::{parse_bd_di, parse_dvd_pfi};
mod locate;
#[cfg(test)]
use locate::{byte_offset_in_title, range_chapter};
pub use locate::{bytes_bad_in_title, chapter_at_offset, locate_ranges};
mod mapfile_path;
#[cfg(test)]
use mapfile_path::mapfile_path_for;
mod mount;
pub(crate) mod pgs_forced_probe;
mod prefetch;
#[cfg(test)]
use prefetch::scan_parses;
pub(crate) use prefetch::scan_prefetch_bytes;
pub mod profile;
mod protection;
pub use protection::{ProtectionLabel};
mod ranking;
use ranking::NAV_CANDIDATE_MIN_DURATION_FRAC;
#[allow(unused_imports)]
pub(crate) use ranking::{TitleRank};
#[cfg(test)]
use ranking::is_complete_feature_presentation;
mod read_ahead;
#[cfg(test)]
use read_ahead::{FileReadAhead, is_plain_file_name};
mod scan_reads;
pub(crate) use scan_reads::ScanReads;
mod selection;
mod selection_partition;
pub(crate) use selection::DeclaredTrack;
pub use selection::{ContentSegment, EpisodeEvidence, TitleSelectionEvidence};
mod stream_scan;
#[cfg(test)]
use stream_scan::{
    FE_REREAD_PAUSE, FE_REREADS_PER_FILE, FE_REREADS_PER_SCAN, StreamScan, merged_extents,
};
use stream_scan::{FeRereads, bus_map};
mod streams;
pub use streams::{AudioChannels, AudioStream, Codec, ColorSpace, FrameRate, HdrFormat, MP2_EXTENSION_LABEL, MVC_DEPENDENT_LABEL, Resolution, SampleRate, Stream, SubtitleStream, VideoStream};
#[allow(unused_imports)]
pub(crate) use streams::{CodecKind, MeasuredCicp};
mod text_ids;
pub(crate) use text_ids::xml_text;
pub use text_ids::{Lang};
#[allow(unused_imports)]
pub(crate) use text_ids::{ClipId};
mod title;
#[cfg(test)]
use title::chapter_name;
pub(crate) use title::numbered_chapters;
pub use title::{Chapter, Clip, DiscTitle, Extent};
mod truehd;
pub(crate) use truehd::correct_truehd_stream;
#[cfg(test)]
pub(crate) mod scan_order_tests;

use crate::consts::SECTOR_BYTES_U64;
use crate::drive::Drive;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::udf;

// Re-export label classification enums alongside AudioStream / SubtitleStream
// so the public surface keeps the structured metadata together. Callers map
// these to display text in their own locale.
pub use crate::labels::{LabelPurpose, LabelQualifier};
pub use extract::{ExtractOptions, ExtractResult, FileResult};
pub use profile::{AudioTrack, DiscProfile, SubtitleTrack, VideoTrack};
#[allow(unused_imports)]
pub(crate) use profile::{TitleProfile};

// ─── Public types ───────────────────────────────────────────────────────────

/// A scanned disc: DVD, Blu-ray, UHD or HD DVD.
#[derive(Debug)]
pub struct Disc {
    /// UDF Volume Identifier from Primary Volume Descriptor (always present)
    pub volume_id: String,
    /// Disc title from the XML files under `BDMV/META`; `None` when none states one
    pub meta_title: Option<String>,
    /// Disc format (UHD, FMTS, Blu-ray, HD DVD, DVD, or Unknown)
    pub format: DiscFormat,
    /// Disc capacity in sectors
    pub capacity_sectors: u32,
    /// Disc capacity in bytes
    pub capacity_bytes: u64,
    /// Number of layers (1-4; 3 on a BD-100 or triple-layer HD DVD): the drive's count when
    /// `layer_map` is set, else estimated from capacity ([`DiscFormat::layers`])
    pub layers: u8,
    /// Drive-reported layer layout (READ DISC STRUCTURE 00h); None for image input or
    /// when the drive did not answer
    pub layer_map: Option<LayerMap>,
    /// Titles in main-feature order: `titles[0]` is the selected main feature (nav or
    /// authoring pick first, else largest physical size), not necessarily the longest
    pub titles: Vec<DiscTitle>,
    /// Disc region: a DVD's VMG region mask, [`DiscRegion::Free`] for UHD (region-free by
    /// spec), and [`DiscRegion::Unknown`] for Blu-ray and HD DVD, whose region check is
    /// the disc's own program code rather than a static field.
    pub region: DiscRegion,
    /// AACS state. `None` without AACS, on a DVD (CSS protects it, whatever AACS folder it
    /// carries), or when its unit key file could not be read
    pub aacs: Option<AacsState>,
    /// CSS key state from an image scan; `None` for a clear disc and for every live scan,
    /// whose keys are cracked per title at read time
    pub css: Option<crate::css::CssState>,
    /// Whether the scan found protected content: AACS on any source, CSS on an image. A
    /// live scan does not judge CSS, so it is false for a CSS DVD in a drive
    /// ([`Disc::keys_per_title`]); its keys are cracked per title at read time. False with
    /// `css_error` set to a read error: too little of an image was read to see scrambling.
    pub encrypted: bool,
    /// Why the AACS step fell short: the unit key file could not be read (`aacs` is `None`), or
    /// is blank or lost its key block (`aacs` is `Some`; a key proven on the content still opens
    /// the disc), or the handshake of a bus-encrypted disc failed or gave no bus key (`aacs` is
    /// `Some`, and reads that need it are refused). Without bus encryption a failed handshake is
    /// only logged. A missing disc key is never recorded here: the scan looks none up,
    /// [`KeyRing::acquire`](crate::keys::KeyRing::acquire) does. `None` when nothing failed or
    /// the disc has no AACS.
    pub aacs_error: Option<crate::error::Error>,
    /// Why an image scan has no CSS key. [`Error::CssKeyMissing`](crate::error::Error::CssKeyMissing):
    /// scrambled sectors seen, no key found; every gate refuses the disc with `CssNoDiscKey`.
    /// A read error: too little of the content could be sampled; each title's own crack decides,
    /// also when scrambled sectors were seen (`encrypted` is then true).
    /// `None` when no key was needed or one was recovered, when a few packs alone are marked
    /// scrambled (taken as damage), and for a live scan.
    pub css_error: Option<crate::error::Error>,
    /// Content format (BD transport stream vs DVD program stream)
    pub content_format: ContentFormat,
}

/// Content format — determines how sectors are interpreted downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ContentFormat {
    /// Blu-ray BD Transport Stream (192-byte packets)
    BdTs,
    /// MPEG-2 Program Stream: HD-DVD (`.evo`) and plain program-stream files. For AACS
    /// content this selects the PS-aware encrypted-flag / structural checks.
    MpegPs,
    /// The program stream of a DVD-Video title (`.vob`), set only by the DVD scan: the same
    /// container as [`Self::MpegPs`], plus what is DVD's alone (CSS, DVD navigation packs,
    /// extents that are IFO cells). No other source gets the DVD-only stages.
    DvdPs,
}

impl ContentFormat {
    /// Whether the sectors hold an MPEG-2 program stream (DVD or not).
    pub(crate) fn is_program_stream(self) -> bool {
        matches!(self, Self::MpegPs | Self::DvdPs)
    }

    // HD DVD's AACS (`.evo`): keys numbered per pack by the CPI's TITLE_KEY_PTR and
    // proven on decrypted packs (`[HD]` §4.3.2), not on BD's CPI-flagged units.
    pub(crate) fn aacs_per_pack(self) -> bool {
        self == Self::MpegPs
    }
}

/// How a live disc's bus barrier was removed: by the drive's firmware unlocker
/// at `init()`, the AACS host-certificate handshake, or CSS bus authentication.
/// See [`Disc::bus_route`]; [`BusRoute::name`] is the registered unlocker's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BusRoute {
    /// The named firmware unlocker unlocked the drive.
    Firmware(&'static str),
    /// The AACS host-certificate handshake.
    HostCert,
    /// CSS bus authentication (DVD).
    CssAuth,
}

impl BusRoute {
    /// The name of the registered unlocker that provides this route.
    pub fn name(self) -> &'static str {
        crate::unlock_bridge::unlocker_routes()
            .into_iter()
            .find(|(_, route)| *route == self)
            .map_or("", |(name, _)| name)
    }
}

/// Disc format.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DiscFormat {
    /// 4K UHD Blu-ray (HEVC 2160p)
    Uhd,
    /// UHD Blu-ray with AACS 2.1 FMTS content — the main feature is a `.fmts`
    /// clip (M2TS transport stream plus interleaved forensic variant segments).
    /// A BD-tree disc (enumerated by `Disc::scan_bluray_titles`); distinct
    /// from [`DiscFormat::Uhd`] only in the container + AACS generation.
    Fmts,
    /// Standard Blu-ray (1080p/1080i)
    BluRay,
    /// HD-DVD — `HVDVD_TS/` tree with `.evo` (Enhanced VOB, MPEG program stream)
    /// clips. A tree-level peer of DVD/BD, enumerated by its own scanner.
    HdDvd,
    /// DVD
    Dvd,
    /// Unknown
    Unknown,
}

/// Disc playback region.
#[derive(Debug, Clone, PartialEq)]
pub enum DiscRegion {
    /// Region-free: every UHD disc, and a DVD whose mask prohibits no region.
    Free,
    /// Blu-ray regions (A/B/C or combination). No scan yields it: a Blu-ray records no region,
    /// so it is [`DiscRegion::Unknown`].
    BluRay(Vec<BdRegion>),
    /// DVD regions the disc plays in (1-8 or combination); empty when the disc's
    /// region mask prohibits every region.
    Dvd(Vec<u8>),
    /// Not recorded anywhere a scan can read: a Blu-ray or HD DVD enforces region in
    /// its own navigation program (BD checks player register PSR20), not a static field.
    Unknown,
}

/// Blu-ray region codes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BdRegion {
    /// Region A/1 -- Americas, East Asia (Japan, Korea, Southeast Asia)
    A,
    /// Region B/2 -- Europe, Africa, Australia, Middle East
    B,
    /// Region C/3 -- Central/South Asia, China, Russia
    C,
}

// ─── Encryption ─────────────────────────────────────────────────────────────

/// AACS decryption state for a disc.
pub struct AacsState {
    /// AACS version (1 or 2)
    pub version: u8,
    /// Whether the content certificate declares bus encryption. Without a usable one: true when
    /// it does not parse, or on a live disc known to be UHD; else false
    pub bus_encryption: bool,
    /// The bus encryption flag of the disc's content certificate, for display; `None` when no
    /// certificate could be read.
    pub bus_encryption_flag: Option<bool>,
    /// MKB version from disc (e.g. 68, 77)
    pub mkb_version: Option<u32>,
    /// Disc hash (SHA1 of Unit_Key_RO.inf) -- hex string with 0x prefix
    pub disc_hash: String,
    /// Volume ID (16 bytes) -- from SCSI handshake
    pub volume_id: [u8; 16],
    /// Raw `Unit_Key_RO.inf` bytes (encrypted unit keys + CPS map). Stashed at
    /// scan so an external resolver (key-resolver) can derive the unit keys
    /// from a VUK without re-reading the disc. Empty when not captured. Shared:
    /// [`Disc::inputs`] and key acquisition take a refcount, never a copy.
    pub uk_ro: std::sync::Arc<[u8]>,
    /// Raw MKB bytes (`MKB_RO.inf`). Stashed at scan so an external resolver can
    /// walk it (device/processing key → media key). Empty when not captured.
    /// Shared like `uk_ro` (1-4 MB on UHD).
    pub mkb: std::sync::Arc<[u8]>,
}

impl AacsState {
    /// The raw `Unit_Key_RO.inf` bytes (empty when not captured).
    pub(crate) fn uk_ro_bytes(&self) -> &[u8] {
        &self.uk_ro
    }

    /// The raw MKB bytes (empty when not captured).
    pub fn mkb_bytes(&self) -> &[u8] {
        &self.mkb
    }
}

// Redacting `Debug`: `AacsState` is public via `Disc.aacs` and carries the Volume ID and the
// raw key-input files. The Volume ID prints as redacted, the files by length only. Guarded by
// `aacs_state_debug_is_redacted`.
impl std::fmt::Debug for AacsState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AacsState")
            .field("version", &self.version)
            .field("bus_encryption", &self.bus_encryption)
            .field("bus_encryption_flag", &self.bus_encryption_flag)
            .field("mkb_version", &self.mkb_version)
            .field("disc_hash", &self.disc_hash)
            .field("volume_id", &"<redacted>")
            .field("uk_ro_len", &self.uk_ro.len())
            .field("mkb_len", &self.mkb.len())
            .finish()
    }
}

// ─── Disc scanning ──────────────────────────────────────────────────────────

/// AACS host credentials for the live-drive authenticated handshake.
///
/// Optional and source-agnostic: an ISO scan has no handshake at all, and a
/// live drive without supplied credentials simply skips cert auth. The
/// caller supplies the host cert(s) from wherever it likes — today the keydb's
/// `host_certs()`, tomorrow a cert file or built-in. Decoupled from the key
/// source: a locked drive needs the cert to unlock even when the decryption key
/// comes from an online service.
#[derive(Default, Clone)]
pub struct DriveCredentials {
    /// Host certificate(s) + private key(s) for the SCSI AACS handshake.
    pub host_certs: Vec<crate::aacs::types::HostCert>,
}

/// Options for disc scanning.
///
/// libfreemkv is lookup-free — it resolves no keys. The caller resolves a key
/// out-of-band through [`KeyRing::acquire`](crate::keys::KeyRing::acquire). The
/// only scan input is the optional drive credentials for the live-drive
/// authenticated handshake.
#[derive(Default)]
pub struct ScanOptions {
    /// Host credentials for the live-drive AACS handshake. `None` for ISO
    /// scans, or a live drive where cert auth should be skipped.
    ///
    /// They count as one source of host certificates, asked before [`Self::key_sources`].
    /// Certificates are never compiled into the library.
    pub credentials: Option<DriveCredentials>,
    /// The application's key sources, asked in order for a host certificate (via
    /// [`crate::KeySource::host_certs_with_halt`]). Each is asked only when the drive needs a
    /// certificate and the sources before it did not open it, and each gives one: the best of
    /// its valid ones. Empty by default. The scan resolves no keys from them; that stays with
    /// `KeyRing::acquire`.
    pub key_sources: Vec<Box<dyn crate::KeySource>>,
    /// Optional cooperative-cancellation token. When set, long scan-time
    /// loops (notably an image's CSS known-plaintext crack, up to 50_000 sectors) poll it
    /// and bail out cleanly so a scan-phase watchdog or operator Stop is never stuck behind
    /// a hang.
    pub halt: Option<crate::halt::Halt>,
    /// Read the PGS subtitle streams during the scan to detect forced-narrative
    /// tracks from their content (the `forced_on_flag`), matching what the mux
    /// derives during a rip. OFF by default — it reads the clip's PGS content,
    /// which is slow, so only callers that want authoritative forced flags in the
    /// scanned title (e.g. `freemkv info`) opt in. The rip path leaves it off:
    /// the muxer detects forced during muxing without a second read.
    pub probe_forced_subtitles: bool,
    /// The caller copies sectors raw (a raw disc→ISO copy). No effect on the scan since
    /// an unreadable `Unit_Key_RO.inf` never fails it; kept for source compatibility.
    pub raw_copy: bool,
}

/// Quick disc identification — name, format, capacity. No title/stream parsing.
#[derive(Debug)]
pub(crate) struct DiscId {
    /// UDF Volume Identifier (always present, e.g. "SAMPLE_FILM")
    pub volume_id: String,
    /// Disc title from META/DL/bdmt_eng.xml (e.g. "Sample Film")
    pub meta_title: Option<String>,
    /// Disc format, from the file tree and the AACS MKB. A Blu-ray tree with no readable MKB
    /// reads as [`DiscFormat::BluRay`]: only a full scan, which sees the titles, can tell a UHD
    /// one
    pub format: DiscFormat,
    /// Disc capacity in sectors
    pub capacity_sectors: u32,
    /// Whether the disc is AACS-encrypted: it has an AACS directory and, on HD DVD, its packs
    /// are not proven clear (a decrypted rip keeps the directory). Never for a DVD, whose
    /// content is CSS.
    pub encrypted: bool,
    /// Number of layers (1-3), estimated from capacity ([`DiscFormat::layers`])
    pub layers: u8,
}

impl DiscId {
    /// Best available name: meta_title, else the volume_id as it is, not made readable
    /// (e.g. `SAMPLE_FILM`).
    pub fn name(&self) -> &str {
        self.meta_title.as_deref().unwrap_or(&self.volume_id)
    }
}

impl Disc {
    /// Scan a disc — parse filesystem, playlists, streams, and capture AACS
    /// inputs; the session must be open. Order: (1) DVD only: CSS bus-auth, (2) read
    /// capacity + UDF, (3) the AACS files (`Unit_Key_RO.inf`, content cert, MKB) with
    /// plain READs, (4) the AACS handshake if AACS, (5) titles + labels.
    ///
    /// A live AACS disc whose `Unit_Key_RO.inf` cannot be read is warned and scanned on,
    /// with [`Error::AacsKeyFileUnreadable`] recorded and every key refused. Sectors that hang
    /// the drive are damage; a drive that answers nowhere, or fails in a handshake, ends the scan.
    /// `opts.halt` is the scan's op token unless the drive has one attached (§2.2).
    pub fn scan(session: &mut Drive, opts: &ScanOptions) -> Result<Self> {
        let mut session = session.alias(opts.halt.as_ref());
        // The wired key may be another disc's. A scan that fails leaves it as it was.
        let wired = session.take_bus_stage();
        let scanned = Self::scan_live(&mut session, opts).and_then(|disc| {
            // LS6: a Stop after the last CDB still ends the scan; no `Disc` is returned.
            session.check_token()?;
            Ok(disc)
        });
        if scanned.is_err() {
            session.restore_bus_stage(wired);
        }
        scanned
    }

    fn scan_live(session: &mut Drive, opts: &ScanOptions) -> Result<Self> {
        let dvd = session.disc_is_dvd()?;
        session.set_css_unlocked(false);
        // Max read speed; removes riplock on DVD.
        match session.raise_speed()? {
            Some(kbs) => {
                tracing::info!(target: "freemkv::drive", read_kbs = kbs, dvd, "drive read speed")
            }
            None => tracing::info!(target: "freemkv::drive", dvd, "drive read speed not reported"),
        }
        // CSS bus-auth before any read, else the UDF prefetch hits scrambled VOB extents.
        if dvd {
            Self::css_bus_step(session)?;
        }

        tracing::info!(target: "freemkv::scan", "phase: reading UDF filesystem");
        let (capacity, mut buffered, udf_fs) = Self::read_udf(session)?;
        tracing::info!(target: "freemkv::scan", capacity, "phase: UDF read");
        // Pre-read the small files the scan parses (AACS, MPLS, CLPI, META, *.bdmv): one
        // command each otherwise.
        let bd = udf_fs.find_dir("/BDMV").is_some();
        let mut reads = ScanReads::buffered(&mut buffered);
        let ranges = udf_fs.metadata_sector_ranges_for(&mut reads, &|p| scan_prefetch_bytes(bd, p));
        // A Stop or a dead drive ends the scan here; otherwise the prefetch is optional.
        reads.verdict(Ok(()))?;
        if let Ok(ranges) = ranges {
            buffered.prefetch_ranges(&ranges)?;
        }

        let mut reads = ScanReads::buffered(&mut buffered);
        let got = aacs_present(&mut reads, &udf_fs, opts.halt.as_ref());
        let present = reads.verdict(got)?;
        let aacs = if present {
            // A DVD with /AACS gets no handshake, so its key file keeps the image rule.
            let from = if dvd {
                encrypt::CaptureFrom::Image
            } else {
                encrypt::CaptureFrom::Live
            };
            let mut reads = ScanReads::buffered(&mut buffered);
            let cap = encrypt::capture(&mut reads, &udf_fs, from);
            let cap = reads.verdict(cap)?;
            let bus = if !dvd {
                tracing::info!(target: "freemkv::scan", "phase: AACS handshake");
                encrypt::aacs_bus_step(buffered.inner_mut(), opts, &cap.mkb)?
            } else if buffered.inner_mut().unlocked_by().is_some() {
                encrypt::BusOutcome::FirmwareUnlocked
            } else {
                encrypt::BusOutcome::FileOrIso
            };
            Some((cap, bus))
        } else {
            None
        };
        let mut disc = Self::live_finish(buffered, capacity, udf_fs, aacs, opts)?;
        // The drive's own layer count (and DVD-family break) overrides the capacity
        // estimate; no answer keeps the estimate.
        if disc.format != DiscFormat::Unknown {
            // The medium, not the tree, picks the query: a BDMV tree can sit on a DVD (AVCHD)
            // and a VIDEO_TS tree on a BD, so a DVD tree on no DVD profile asks BD, then DVD.
            let sectors = disc.capacity_sectors;
            let dvd_family = dvd || disc.format == DiscFormat::HdDvd;
            let mut map = layer_map::read(session, dvd_family, sectors);
            if map.is_none() && !dvd_family && disc.format == DiscFormat::Dvd {
                map = layer_map::read(session, true, sectors);
            }
            if let Some(m) = map {
                disc.layers = m.layers;
                disc.layer_map = Some(m);
            }
        }
        Ok(disc)
    }

    // `finish` over the live reader, then the drive's bus wiring from the bus outcome.
    fn live_finish(
        mut buffered: udf::BufferedSectorReader<'_, Drive>,
        capacity: u32,
        udf_fs: udf::UdfFs,
        aacs: Option<(encrypt::AacsCapture, encrypt::BusOutcome)>,
        opts: &ScanOptions,
    ) -> Result<Self> {
        let bus_key = aacs.as_ref().and_then(|(c, b)| encrypt::bus_key(c, b));
        // The op token: the drive's attached token (the `opts.halt` alias or the caller's).
        let op = buffered.inner_mut().token().cloned();
        let rereads = FeRereads::new(op.clone());
        let mut reads = ScanReads::buffered(&mut buffered);
        let streams = Self::bus_stream_files(&mut reads, &udf_fs, bus_key.is_some(), rereads);
        let streams = reads.verdict(streams)?;

        tracing::info!(target: "freemkv::scan", "phase: parsing titles/streams");
        let mut reads = ScanReads::buffered(&mut buffered);
        let disc = Self::finish(&mut reads, capacity, udf_fs, aacs, opts, op.as_ref());
        let disc = reads.verdict(disc)?;
        tracing::info!(target: "freemkv::scan", titles = disc.titles.len(), format = ?disc.content_format, "phase: titles parsed");

        // The SINGLE de-bus point, wired before the caller samples keys or muxes (the
        // metadata reads above ran under Passthrough).
        let session = buffered.into_inner();
        let map = bus_map(streams.files, &disc.titles).with_unmapped(streams.unmapped);
        Self::wire_bus_removal(session, bus_key, map);

        // No CSS key recovery at scan time: DVD CSS keys are re-cracked keylessly at read time.
        tracing::info!(target: "freemkv::scan", format = ?disc.format, titles = disc.titles.len(), "phase: scan complete");
        Ok(disc)
    }

    // CSS bus-auth for a live DVD. A dead bus aborts like `Drive::init`; a Stop is `Halted`.
    fn css_bus_step(session: &mut Drive) -> Result<()> {
        tracing::info!(target: "freemkv::scan", "phase: CSS — bus-auth unlock (pre-scan)");
        let drive_id = session.drive_id.clone();
        let (_, res) = encrypt::bus_step_guard(session, |s| {
            crate::unlock_bridge::run_bus(s, &drive_id, freemkv_unlock::DiscKind::Css)
        })?;
        match res {
            Ok(Some(_)) => session.set_css_unlocked(true),
            Ok(None) => tracing::warn!(
                target: "freemkv::scan",
                "CSS bus-auth unlock declined; scrambled sectors may be unavailable"
            ),
            Err(freemkv_unlock::UnlockError::Transport) => {
                return Err(crate::unlock_bridge::unlock_transport_error());
            }
            Err(e) => tracing::warn!(
                target: "freemkv::scan",
                outcome = ?e,
                "CSS bus-auth unlock did not apply; scrambled sectors may be unavailable"
            ),
        }
        Ok(())
    }
    // The extents an image-time CSS crack scans: the main feature's own, in playback order.
    // `titles` is in `main_feature_order`, not the bare `canonical_title_order`; do not sort here.
    fn image_crack_extents(titles: &[DiscTitle]) -> &[Extent] {
        // Prefer the first title with BOTH video and extents (the main feature)
        // so the CSS crack scans the movie, not a streamless decoy. Falls back
        // to the first title with extents when none has video.
        titles
            .iter()
            .find(|t| t.has_probable_video() && !t.extents.is_empty())
            .or_else(|| titles.iter().find(|t| !t.extents.is_empty()))
            .map(|t| t.extents.as_slice())
            .unwrap_or(&[])
    }

    // The scan saw scrambled sectors and found no key: a whole-disc refusal. A read error in
    // `css_error` is no verdict; each title's own crack decides.
    pub(crate) fn css_uncracked(&self) -> bool {
        matches!(
            self.css_error,
            Some(Error::CssKeyMissing | Error::CssNoDiscKey)
        )
    }

    /// Scan a disc image (ISO or any SectorSource). No SCSI, no handshake.
    /// The AACS key files are captured, but no key is looked up:
    /// [`KeyRing::acquire`](crate::keys::KeyRing::acquire) does that.
    pub fn scan_image(
        reader: &mut dyn SectorSource,
        capacity: u32,
        opts: &ScanOptions,
    ) -> Result<Self> {
        let mut reads = ScanReads::new(reader).with_halt(opts.halt.as_ref());
        let mounted = udf::read_filesystem_sized(&mut reads, capacity);
        let udf_fs = reads.verdict(mounted)?;
        let mut disc = Self::scan_fs(reader, capacity, opts, udf_fs)?;

        // CSS for a raw (still-scrambled) DVD image: recover the title key via
        // known-plaintext crack (no SCSI auth needed). Gated on `DiscFormat::Dvd`,
        // not `MpegPs`, since HD-DVD `.evo` images are also MPEG-PS but AACS.
        if disc.css.is_none() && disc.format == DiscFormat::Dvd && !disc.titles.is_empty() {
            // Copied out so the crack's `disc.css`/`disc.encrypted` writes below
            // don't collide with a live borrow of `disc.titles`. Order is exactly
            // what `image_crack_extents` returns — never re-sorted here.
            let main_extents = Self::image_crack_extents(&disc.titles).to_vec();
            if !main_extents.is_empty() {
                // 32 sectors a read: an image needs no drive-sized batch.
                let mut reads = ScanReads::new(reader);
                let halt = opts.halt.as_ref();
                let scan = crate::css::crack_key_scan(
                    &mut reads,
                    &main_extents,
                    32,
                    halt,
                    crate::css::MAX_TRIES,
                );
                let few = scan.few();
                // A gone source or a Stop is not a verdict on the content.
                reads.verdict(Ok(()))?;
                match scan.outcome {
                    crate::css::CrackOutcome::Cracked(state) => {
                        tracing::info!(target: "freemkv::scan", "image css: title key recovered via known-plaintext crack");
                        disc.css = Some(state);
                        disc.encrypted = true;
                    }
                    crate::css::CrackOutcome::ScrambledUncracked if few => {
                        tracing::warn!(target: "freemkv::scan", "image css: a few packs are marked scrambled and yield no key; taken as damage");
                        // Most of the sample did not read: no verdict, as when none of it does.
                        if scan.lost {
                            disc.css_error = scan.read_err;
                        }
                    }
                    crate::css::CrackOutcome::ScrambledUncracked
                        if scan.lost && !scan.locked && scan.read_err.is_some() =>
                    {
                        tracing::warn!(target: "freemkv::scan", "image css: scrambled sectors seen, but most of the sample could not be read; each title's own crack decides");
                        disc.encrypted = true;
                        disc.css_error = scan.read_err;
                    }
                    crate::css::CrackOutcome::ScrambledUncracked => {
                        // Scrambled image data with no recoverable key — a hard
                        // failure, surfaced so the mux path doesn't pass scrambled
                        // MPEG through as plaintext (garbage at exit 0).
                        tracing::warn!(target: "freemkv::scan", "image css: scrambled sectors seen but no title key cracked");
                        disc.encrypted = true;
                        disc.css_error = Some(crate::error::Error::CssKeyMissing);
                    }
                    crate::css::CrackOutcome::Unencrypted => {}
                    crate::css::CrackOutcome::Halted => return Err(Error::Halted),
                    // No verdict either way: record the read fault and refuse nothing. The
                    // per-title crack (the mux always re-cracks) reports it for that title.
                    crate::css::CrackOutcome::Unreadable(e) => {
                        tracing::warn!(target: "freemkv::scan", code = e.code(), "image css: crack extent unreadable");
                        disc.css_error = Some(e);
                    }
                }
            }
        }

        // As the live scan: a Stop after the last read still ends the scan.
        if let Some(h) = &opts.halt {
            h.check()?;
        }
        Ok(disc)
    }

    // Image scan body (no SCSI): capture the AACS files, then `finish`. A missing
    // `Unit_Key_RO.inf` is recorded, not fatal (decrypted folders, deferred mux).
    fn scan_fs(
        reader: &mut dyn SectorSource,
        capacity: u32,
        opts: &ScanOptions,
        udf_fs: udf::UdfFs,
    ) -> Result<Self> {
        let mut reads = ScanReads::new(reader).with_halt(opts.halt.as_ref());
        let present = match aacs_present(&mut reads, &udf_fs, opts.halt.as_ref()) {
            Ok(present) => present,
            Err(e) => return reads.verdict(Err(e)),
        };
        let aacs = if present {
            match encrypt::capture(&mut reads, &udf_fs, encrypt::CaptureFrom::Image) {
                Ok(cap) => Some((cap, encrypt::BusOutcome::FileOrIso)),
                Err(e) => return reads.verdict(Err(e)),
            }
        } else {
            None
        };
        let halt = opts.halt.as_ref();
        let disc = Self::finish(&mut reads, capacity, udf_fs, aacs, opts, halt);
        reads.verdict(disc)
    }

    // Everything after the AACS bus step, for live and image scans alike: the AACS
    // verdict, titles, labels, format. `aacs` is `None` for a disc with no AACS dir. `reader` is
    // a `ScanReads`, whose verdict the caller takes: some steps here go on past a failed read.
    fn finish(
        reader: &mut dyn SectorSource,
        capacity: u32,
        udf_fs: udf::UdfFs,
        aacs: Option<(encrypt::AacsCapture, encrypt::BusOutcome)>,
        opts: &ScanOptions,
        halt: Option<&crate::halt::Halt>,
    ) -> Result<Self> {
        let t0 = std::time::Instant::now();
        tracing::info!(target: "freemkv::scan", phase = "finish", "begin");
        // A DVD's content is CSS, whatever AACS folder it carries.
        let dvd_tree = udf_fs.find_dir("/BDMV").is_none()
            && udf_fs.find_dir("/HVDVD_TS").is_none()
            && udf_fs.find_dir("/VIDEO_TS").is_some();
        let aacs = aacs.filter(|_| !dvd_tree);
        let mut encrypted = aacs.is_some();
        // Lookup-free: the state carries the disc's AACS inputs but no key; the caller
        // resolves one into a `KeyRing`.
        let (mut aacs, mut aacs_error) = match aacs {
            Some((cap, bus)) => encrypt::resolve_aacs(cap, &bus),
            None => (None, None),
        };
        // The labels pass below binds by the clip that carries each stream, which only the title
        // scan's playlists say: the record must live until then. Also saves a second parse.
        let _playlist_stash = crate::labels::stash_scope();

        // 3. Titles + container — dispatched by on-disc tree (HD-DVD/DVD peers,
        // FMTS shares the BD tree; FORMAT is a separate axis derived below). DVD
        // resolves its main feature via First-Play nav (issue #40) as `nav_feature`.
        let mut dvd_nav_feature: Option<u16> = None;
        let mut dvd_region: Option<DiscRegion> = None;
        let (mut titles, content_format) = if udf_fs.find_dir("/BDMV").is_some() {
            (
                Self::scan_bluray_titles(reader, &udf_fs, halt)?,
                ContentFormat::BdTs,
            )
        } else if udf_fs.find_dir("/HVDVD_TS").is_some() {
            // An AACS directory over EVOs whose packs are all unscrambled is a decrypted rip.
            if encrypted
                && hddvd::hddvd_content_scrambled(reader, &udf_fs, capacity)? == Some(false)
            {
                tracing::info!(
                    target: "freemkv::scan",
                    "HD DVD carries an AACS directory but its EVO packs are clear: not encrypted"
                );
                (encrypted, aacs, aacs_error) = (false, None, None);
            }
            (
                Self::scan_hddvd_titles(reader, &udf_fs, halt)?,
                ContentFormat::MpegPs,
            )
        } else if udf_fs.find_dir("/VIDEO_TS").is_some() {
            let (dvd_titles, nav, region) = Self::scan_dvd_titles(reader, &udf_fs, halt)?;
            dvd_nav_feature = nav;
            dvd_region = Some(region);
            (dvd_titles, ContentFormat::DvdPs)
        } else {
            (Vec::new(), ContentFormat::BdTs)
        };
        // Title ordering: titles[0] should be the canonical main feature. Naive
        // "longest duration first" misranks branching UHDs (see `canonical_title_order`);
        // sort so `-t 1` / autorip / `.first()` converge on the real movie.
        let capacity_bytes = capacity as u64 * SECTOR_BYTES_U64;
        titles.sort_by_cached_key(|t| Self::canonical_key(t, capacity_bytes));

        // 4. Metadata + labels
        let meta_title = Self::read_meta_title(reader, &udf_fs);
        let feature_hint = crate::labels::apply(reader, &udf_fs, &mut titles);

        // Authoritative signal: run the disc's own HDMV First-Play nav (`bdnav` VM)
        // to see which playlist it plays; BDMV only, `None` on BD-J/non-convergence,
        // restricted to non-trivial video titles so a logo/pre-roll isn't picked.
        let nav_feature = if udf_fs.find_dir("/BDMV").is_some() {
            let longest_video_dur = titles
                .iter()
                .filter(|t| t.has_probable_video())
                .map(|t| t.duration_secs)
                .fold(0.0_f64, f64::max);
            // Candidates: real-video titles at least half as long as the longest
            // probable-video title; the `<= 0.0` arm admits all when no duration
            // is known, so a bare tree still yields a candidate set for the nav.
            let candidates: std::collections::HashSet<u16> = titles
                .iter()
                .filter(|t| {
                    t.has_video()
                        && (longest_video_dur <= 0.0
                            || t.duration_secs
                                >= NAV_CANDIDATE_MIN_DURATION_FRAC * longest_video_dur)
                })
                .map(|t| t.playlist_id)
                .collect();
            crate::bdnav::resolve_feature(reader, &udf_fs, |id| candidates.contains(&id))
        } else {
            // DVD: the First-Play nav pick resolved during `scan_dvd_titles`.
            // Restrict it to a video-bearing title, the same guard the BD path
            // applies, so a nav result pointing at a streamless entry cannot win.
            dvd_nav_feature
                .filter(|id| titles.iter().any(|t| t.playlist_id == *id && t.has_video()))
        };

        // Authoritative main-feature ordering, refined once labels have run:
        // `nav_feature` wins outright, else a play-all composite is demoted and
        // `feature_hint` promoted; the sort above runs first for label anchoring.
        Self::sort_titles_by_main_feature(
            &mut titles,
            capacity_bytes,
            feature_hint.as_ref(),
            nav_feature,
        );

        // Optional content-based forced-subtitle detection. `info` opts in so its
        // forced flags match the muxer's rip-time result (shared PGS classifier);
        // rip leaves it off since the muxer detects forced without a second read.
        if opts.probe_forced_subtitles {
            Self::probe_forced_subtitles_for_bdts_titles(reader, &mut titles, halt);
            Self::probe_forced_subtitles_for_dvd_titles(reader, &mut titles, halt);
            // The probes swallow a Stop; surface it as the live scan does.
            if let Some(h) = halt {
                h.check()?;
            }
        }
        crate::labels::fill_defaults(&mut titles);

        // 5. Format (AACS MKB generation → BD/UHD/FMTS; tree → HD-DVD/DVD), layers and
        //    region: the DVD's VMG mask, region-free UHD, otherwise not statically recorded.
        let format = Self::detect_disc_format(reader, &udf_fs, &titles)?;
        let layers = format.layers(capacity);
        let region = dvd_region.unwrap_or_else(|| format.default_region());

        // 6. CSS: `scan_image` cracks the title key after this returns and `scan_live` only
        // runs bus-auth. The reader-based crack is NOT run here: on a CSS disc it would
        // fail ~50,000 sectors one-by-one.
        let css = None;

        tracing::info!(
            target: "freemkv::scan",
            phase = "finish",
            titles = titles.len(),
            encrypted,
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "end"
        );
        // The model lives as long as the session: drop the growth slack of push-built Vecs.
        titles.shrink_to_fit();
        for t in &mut titles {
            t.extents.shrink_to_fit();
            t.clips.shrink_to_fit();
            t.streams.shrink_to_fit();
            t.chapters.shrink_to_fit();
        }
        let disc = Disc {
            volume_id: udf_fs.volume_id.clone(),
            meta_title,
            format,
            capacity_sectors: capacity,
            capacity_bytes,
            layers,
            titles,
            region,
            aacs,
            css,
            encrypted,
            aacs_error,
            // The image scan cracks CSS after this returns and sets it (`scan_image`).
            css_error: None,
            layer_map: None,
            content_format,
        };

        // Structured scan diagnostic block (--log-level 3): emits per-title/stream/
        // decision/AACS rows under `freemkv::diag`, a no-op unless enabled. (DVD
        // per-cell rows are emitted earlier, before per-cell detail is lowered away.)
        crate::diag::dump_disc(&disc);

        Ok(disc)
    }

    // ── Internal helpers ────────────────────────────────────────────────────

    // Content-based forced-subtitle detection, restricted to `BdTs` titles — gates on STREAM
    // CONTAINER not disc-tree format (only BdTs carries PES-wrapped PGS).
    fn probe_forced_subtitles_for_bdts_titles(
        reader: &mut dyn SectorSource,
        titles: &mut [DiscTitle],
        halt: Option<&crate::halt::Halt>,
    ) {
        // One cache across every title: playlists overwhelmingly reference the
        // same handful of clips, so without memoisation the same extents are
        // re-read from the drive once per playlist — 30-150 times on a Blu-ray.
        let mut cache = pgs_forced_probe::ForcedProbeCache::new();
        for title in titles.iter_mut() {
            if title.content_format == ContentFormat::BdTs {
                pgs_forced_probe::probe_and_set_forced(reader, title, &mut cache, halt);
            }
        }
    }

    // Content-based forced-subtitle detection for DVD VobSub titles (FSTA_DSP), the DVD
    // counterpart of the PGS probe above; it only adds `forced`, never clears the IFO's.
    fn probe_forced_subtitles_for_dvd_titles(
        reader: &mut dyn SectorSource,
        titles: &mut [DiscTitle],
        halt: Option<&crate::halt::Halt>,
    ) {
        let mut cache = dvd_forced_probe::DvdForcedProbeCache::default();
        for title in titles.iter_mut() {
            if title.content_format == ContentFormat::DvdPs {
                dvd_forced_probe::probe_and_set_forced(reader, title, &mut cache, halt);
            }
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
