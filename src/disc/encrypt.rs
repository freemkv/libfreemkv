//! AACS scan steps: capture the key files, run the handshake, record the verdict.

use super::*;
use crate::error::{Error, Result};
use crate::keys::evidence::{fatal_read_of, survivable};
use crate::sector::SectorSource;
use crate::udf;
use freemkv_unlock::{CertRouteFailure, SupplyStopped};

/// Result of SCSI AACS handshake (ECDH authentication).
/// Only available when scanning from a real drive, not ISO images.
pub(super) struct HandshakeResult {
    pub volume_id: [u8; 16],
    pub read_data_key: Option<[u8; 16]>,
    /// Always `None`: the unlockers report a missing bus key, not why it is missing. So an
    /// empty value in the `aacs_verdict` log says nothing about the bus-key read.
    pub read_data_key_err: Option<u16>,
    /// True when the VID came from an unlocker that unlocked the drive, so bus encryption is
    /// already removed AT THE DRIVE (firmware, not AKE). The bus-key gate must credit this the
    /// same as a cert `read_data_key`.
    pub drive_unlocked: bool,
}

// Redacting `Debug`: `volume_id` and `read_data_key` (the AACS 2.0 bus key) are
// secret; print only shape. Guarded by `handshake_result_debug_is_redacted`.
impl std::fmt::Debug for HandshakeResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandshakeResult")
            .field("volume_id", &"<redacted>")
            .field("read_data_key", &self.read_data_key.map(|_| "<redacted>"))
            .field("read_data_key_err", &self.read_data_key_err)
            .field("drive_unlocked", &self.drive_unlocked)
            .finish()
    }
}

/// Where a scan's sectors come from, as far as AACS bus encryption is concerned.
#[derive(Clone, Copy)]
pub(super) enum BusSource<'a> {
    /// Image or folder: bus encryption is never applied on read.
    FileOrIso,
    /// Live drive whose handshake (cert or unlocker OEM VID) produced a result.
    Handshake(&'a HandshakeResult),
    /// Live drive whose handshake failed: nothing removed bus encryption.
    HandshakeFailed,
    /// Live drive claimed by a firmware unlocker that returned no VID. The
    /// `freemkv_unlock::Unlocker` contract: a claim means the bus barrier is lifted.
    FirmwareUnlocked,
}

/// The owned outcome of a scan's AACS bus step; [`BusSource`] is its borrowed view.
#[derive(Debug)]
pub(super) enum BusOutcome {
    /// Image or folder: no handshake runs.
    FileOrIso,
    /// Live drive: the handshake (cert AKE or unlocker OEM VID) produced a result.
    Handshake(HandshakeResult),
    /// Live drive: the handshake failed with this error (the bus fault, if a command was lost).
    Failed(Error),
    /// Live drive claimed by a firmware unlocker with no VID.
    FirmwareUnlocked,
}

impl BusOutcome {
    pub(super) fn source(&self) -> BusSource<'_> {
        match self {
            BusOutcome::FileOrIso => BusSource::FileOrIso,
            BusOutcome::Handshake(h) => BusSource::Handshake(h),
            BusOutcome::Failed(_) => BusSource::HandshakeFailed,
            BusOutcome::FirmwareUnlocked => BusSource::FirmwareUnlocked,
        }
    }

    fn handshake(&self) -> Option<&HandshakeResult> {
        match self {
            BusOutcome::Handshake(h) => Some(h),
            _ => None,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            BusOutcome::FileOrIso => "file",
            BusOutcome::Handshake(_) => "handshake",
            BusOutcome::Failed(_) => "failed",
            BusOutcome::FirmwareUnlocked => "firmware",
        }
    }
}

// Single source of truth for "is AACS bus encryption gone for this scan?". Add a NEW removal
// mechanism HERE, never in the gate.
pub(super) fn bus_encryption_removed(bus_encryption: bool, source: BusSource<'_>) -> bool {
    if !bus_encryption {
        return true; // never had it → nothing to remove
    }
    match source {
        BusSource::FileOrIso | BusSource::FirmwareUnlocked => true,
        BusSource::HandshakeFailed => false,
        BusSource::Handshake(h) => h.drive_unlocked || h.read_data_key.is_some(),
    }
}

// The single keep/refuse policy for a captured AACS disc: the error recorded beside the
// state. Without bus encryption a failed handshake blocks nothing, so it is not recorded.
pub(super) fn aacs_verdict(bus_encryption: bool, bus: &BusOutcome) -> Option<Error> {
    if !bus_encryption {
        return None;
    }
    if let BusOutcome::Failed(e) = bus {
        return handshake_class_error(e).or(Some(Error::AacsBusKeyUnavailable));
    }
    if !bus_encryption_removed(bus_encryption, bus.source()) {
        return Some(Error::AacsBusKeyUnavailable);
    }
    None
}

// A copy of `e` if it is a handshake-class failure (the drive's AACS route did not
// work); `None` for every other error.
pub(crate) fn handshake_class_error(e: &Error) -> Option<Error> {
    match e {
        Error::AacsNoHostCert { path } => Some(Error::AacsNoHostCert { path: path.clone() }),
        Error::AacsNoUsableHostCert => Some(Error::AacsNoUsableHostCert),
        Error::AacsCertVerify => Some(Error::AacsCertVerify),
        Error::AacsHostCertRejected => Some(Error::AacsHostCertRejected),
        Error::AacsRawReadUnsupported => Some(Error::AacsRawReadUnsupported),
        Error::AacsVidUnavailable => Some(Error::AacsVidUnavailable),
        Error::AacsBusKeyUnavailable => Some(Error::AacsBusKeyUnavailable),
        Error::AacsDriveIncompatible => Some(Error::AacsDriveIncompatible),
        _ => None,
    }
}

// `Some(true)` for an `INDX0300` index.bdmv, `Some(false)` for another INDX version, `None`
// when there is no readable index (HD DVD, damage). `Err` for a Stop or a dead bus, which say
// nothing about the index.
pub(super) fn index_is_uhd(
    udf_fs: &udf::UdfFs,
    reader: &mut dyn SectorSource,
) -> Result<Option<bool>> {
    let index = udf_fs.read_file_prefix(reader, "/BDMV/index.bdmv", 8);
    let Some(index) = survivable(index.map_err(Into::into), reader)? else {
        return Ok(None);
    };
    let version = index.get(..8).and_then(|v| v.strip_prefix(b"INDX"));
    Ok(version.map(|v| v == b"0300"))
}

// Positive UHD evidence independent of the cert: index.bdmv version "0300"
// (BD-ROM Part 3) or an AACS2 MKB. Unknown is `false`; `Err` for a Stop or a dead bus.
fn disc_is_uhd(udf_fs: &udf::UdfFs, reader: &mut dyn SectorSource) -> Result<bool> {
    use crate::aacs::mkb::{AacsVersion, mkb_type};
    if index_is_uhd(udf_fs, reader)? == Some(true) {
        return Ok(true);
    }
    let paths = crate::aacs::role_paths(udf_fs, crate::aacs::AacsRole::Mkb);
    let mkb = crate::aacs::read_first(&paths, |p| Ok(udf_fs.read_file_prefix(reader, p, 64)?));
    Ok(survivable(mkb, reader)?
        .and_then(|mkb| mkb_type(&mkb))
        .map(|t| t.generation())
        .is_some_and(|g| matches!(g, AacsVersion::V20 | AacsVersion::V21)))
}

// The `Unit_Key_RO.inf` stride version through the shared resolver: cert, then MKB type, then
// index.bdmv. The index is read only when the first two leave the answer open, so a fault
// under it never ends a scan that does not need it.
pub(super) fn stride_version(
    udf_fs: &udf::UdfFs,
    reader: &mut dyn SectorSource,
    cert_major: Option<u8>,
    mkb: &[u8],
) -> Result<u8> {
    let with = |index| crate::aacs::mkb::resolve_aacs_version(cert_major, mkb, index).major();
    if with(Some(true)) == with(Some(false)) {
        return Ok(with(None));
    }
    Ok(with(index_is_uhd(udf_fs, reader)?))
}

/// A disc's AACS files, read before any AACS command is sent to the drive.
pub(super) struct AacsCapture {
    /// `Unit_Key_RO.inf`, or why neither copy could be read.
    pub(super) uk_ro: Result<Vec<u8>>,
    /// The content cert's BEE flag; `None` when the cert is missing or unparseable.
    pub(super) cert_bee: Option<bool>,
    /// The fail-safe bus-encryption verdict (an unknown cert on a UHD counts as bus).
    pub(super) bus_encryption: bool,
    pub(super) version: u8,
    pub(super) mkb: Vec<u8>,
}

/// Where a capture reads from, which decides what an unreadable `Unit_Key_RO.inf` does.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CaptureFrom {
    /// Image or folder: the key-file error is recorded as read (E7000/E6000).
    Image,
    /// Live drive: E7031 is recorded, warned and the scan goes on (keys refused).
    Live,
}

// The disc's MKB, or an empty one when there is none or it cannot be read: a lookup by disc hash
// needs only Unit_Key_RO.inf. `Err` for a Stop or a dead bus.
pub(super) fn mkb_or_empty(reader: &mut dyn SectorSource, udf_fs: &udf::UdfFs) -> Result<Vec<u8>> {
    // The bounded MKB reader, not `read_file` (the ~128 MiB padded MKB would fail).
    let mkb = match Disc::read_mkb_content(reader, udf_fs) {
        Ok(m) => m,
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        Err(Error::AacsNoKeys) => {
            tracing::info!(
                target: "freemkv::disc",
                phase = "scan_aacs_mkb",
                "no MKB on the disc; continuing with an empty MKB (disc-hash lookups are unaffected)."
            );
            Vec::new()
        }
        Err(e) => {
            tracing::warn!(
                target: "freemkv::disc",
                phase = "scan_aacs_mkb",
                error_code = e.code(),
                "MKB unreadable at scan; continuing with an empty MKB: only a key found by disc hash can open this disc, and a \"no key\" refusal may be due to this"
            );
            Vec::new()
        }
    };
    Ok(mkb)
}

// Reads the AACS key files (plain READs, no AACS command). `Err` for a Stop or a dead bus only:
// what a dead bus hides would be taken for a missing file, and the scan would name the wrong
// bus encryption, key stride or MKB and look complete.
pub(super) fn capture(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    from: CaptureFrom,
) -> Result<AacsCapture> {
    use crate::aacs;
    let live = from != CaptureFrom::Image;
    let read = aacs::read_first(&aacs::role_paths(udf_fs, aacs::AacsRole::UnitKey), |p| {
        Ok(udf_fs.read_file(reader, p)?)
    });
    let uk_ro = match (read, from) {
        (Err(e), _) if fatal_read_of(reader, &e) => return Err(e),
        (Err(e), CaptureFrom::Live) => {
            tracing::warn!(
                target: "freemkv::scan",
                phase = "aacs_capture",
                error_code = e.code(),
                "Unit_Key_RO.inf unreadable; scanning on, titles needing keys will not be keyed."
            );
            Err(Error::AacsKeyFileUnreadable)
        }
        (read, _) => read,
    };
    let mut cert_unreadable = false;
    let cc_raw = match aacs::read_first(
        &aacs::role_paths(udf_fs, aacs::AacsRole::ContentCert),
        |p| Ok(udf_fs.read_file(reader, p)?),
    ) {
        // Every copy is blank (`read_first` warned): an unreadable certificate, not one that
        // may hide bus encryption.
        Ok(raw) if aacs::starts_blank(&raw) => {
            cert_unreadable = true;
            None
        }
        Ok(raw) => Some(raw),
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        Err(Error::AacsNoKeys) => None,
        Err(e) => {
            tracing::warn!(
                target: "freemkv::scan",
                phase = "aacs_capture",
                error_code = e.code(),
                "content certificate unreadable; Unit_Key_RO stride from the MKB type or index.bdmv"
            );
            cert_unreadable = true;
            None
        }
    };
    let cc = cc_raw.as_deref().and_then(aacs::inf::parse_content_cert);
    // Fail safe: an unparseable cert, or none on a live disc known to be UHD, may mean bus encryption.
    let bus_encryption = match &cc {
        Some(c) => c.bus_encryption,
        None => cc_raw.is_some() || (live && disc_is_uhd(udf_fs, reader)?),
    };
    if live && cert_unreadable && !bus_encryption {
        tracing::warn!(
            target: "freemkv::scan",
            phase = "aacs_capture",
            "content certificate unreadable: taking the disc as not bus-encrypted; if it is, its streams will not decrypt"
        );
    }
    // Before the handshake, so the log has it whatever opens the drive, or if nothing does.
    let required = match &cc {
        Some(c) if c.bus_encryption => "Yes",
        Some(_) => "No",
        None => "Unknown (no readable content certificate)",
    };
    tracing::info!(
        target: "freemkv::scan",
        phase = "disc_bus_encryption",
        required,
        "Bus Encryption Required: {required}"
    );
    let mkb = mkb_or_empty(reader, udf_fs)?;
    let cert_major = cc.as_ref().map(|c| c.version.major());
    let version = stride_version(udf_fs, reader, cert_major, &mkb)?;
    Ok(AacsCapture {
        uk_ro,
        cert_bee: cc.map(|c| c.bus_encryption),
        bus_encryption,
        version,
        mkb,
    })
}

// Builds the keys-free AACS state from a capture and the bus outcome, records the
// verdict, and emits the scan's single `aacs_verdict` event.
pub(super) fn resolve_aacs(
    cap: AacsCapture,
    bus: &BusOutcome,
) -> (Option<AacsState>, Option<Error>) {
    use crate::aacs;
    let mkb_version = aacs::mkb::mkb_version(&cap.mkb);
    let cert_known = cap.cert_bee.is_some();
    let (state, error) = match cap.uk_ro {
        Err(e) => (None, Some(e)),
        Ok(uk_ro) => {
            // Zeros where the keys lie, in every copy: kept, as keys proven on the content still
            // open the disc. An HD DVD's Title Key File has no such block.
            let damaged = aacs::starts_blank(&uk_ro)
                || (!uk_ro.starts_with(b"DVD_HD_V_TKF") && aacs::key_block_blank(&uk_ro));
            let dh = aacs::inf::disc_hash(&uk_ro);
            let state = AacsState {
                version: cap.version,
                bus_encryption: cap.bus_encryption,
                bus_encryption_flag: cap.cert_bee,
                mkb_version,
                disc_hash: aacs::inf::disc_hash_hex(&dh),
                volume_id: bus.handshake().map(|h| h.volume_id).unwrap_or([0u8; 16]),
                uk_ro: uk_ro.into(),
                mkb: cap.mkb.into(),
            };
            let lost = damaged.then_some(Error::AacsKeyFileUnreadable);
            (Some(state), aacs_verdict(cap.bus_encryption, bus).or(lost))
        }
    };
    let bus_removed = bus_encryption_removed(cap.bus_encryption, bus.source());
    let bus_error = match bus {
        BusOutcome::Failed(e) => Some(e.code()),
        _ => None,
    };
    let rdk_err = bus.handshake().and_then(|h| h.read_data_key_err);
    let has_vid = bus.handshake().is_some_and(handshake_has_volume_id);
    let recorded = error.as_ref().map(|e| e.code());
    // A damaged key file refuses nothing by itself: a key proven on the content still opens.
    let verdict = if matches!(error, Some(Error::AacsKeyFileUnreadable)) && state.is_some() {
        "AACS verdict: the unit key file is blank or lost its keys; only keys proven on the content open this disc"
    } else {
        "AACS verdict: keys for this disc will be refused or cannot be derived"
    };
    if recorded.is_some() {
        tracing::warn!(
            target: "freemkv::scan",
            phase = "aacs_verdict",
            bus_encryption = cap.bus_encryption,
            cert_known,
            bus_removed,
            bus_outcome = bus.label(),
            bus_error_code = bus_error,
            read_data_key_err = rdk_err,
            has_volume_id = has_vid,
            recorded_error_code = recorded,
            mkb_version,
            "{verdict}"
        );
    } else {
        tracing::info!(
            target: "freemkv::scan",
            phase = "aacs_verdict",
            bus_encryption = cap.bus_encryption,
            cert_known,
            bus_removed,
            bus_outcome = bus.label(),
            bus_error_code = bus_error,
            read_data_key_err = rdk_err,
            has_volume_id = has_vid,
            mkb_version,
            "AACS verdict: no blocking error"
        );
    }
    (state, error)
}

// Did the handshake actually carry a Volume ID? A VALUE, so it is testable without tracing.
fn handshake_has_volume_id(h: &HandshakeResult) -> bool {
    h.volume_id != [0u8; 16]
}

// The Read Data Key to de-bus with: dropped when the content cert's BEE flag is clear
// (AACS spec; libaacs gates on `bee && bec`). An unreadable cert keeps the key.
pub(super) fn bus_key(cap: &AacsCapture, bus: &BusOutcome) -> Option<[u8; 16]> {
    let rdk = bus.handshake().and_then(|h| h.read_data_key)?;
    if cap.cert_bee == Some(false) {
        tracing::info!(target: "freemkv::scan", "content cert BEE=0: bus removal off");
        return None;
    }
    Some(rdk)
}

// The scan's host certificates, one source at a time and only when the cert route asks: the
// explicit credentials, then each key source in order. A source that fails counts as empty.
struct ScanCertSupply<'a> {
    credentials: Option<&'a DriveCredentials>,
    sources: std::slice::Iter<'a, Box<dyn crate::KeySource>>,
    halt: Option<crate::halt::Halt>,
    /// The disc's MKB, for its Host Revocation List.
    mkb: &'a [u8],
}

impl<'a> ScanCertSupply<'a> {
    fn new(opts: &'a ScanOptions, mkb: &'a [u8], halt: Option<crate::halt::Halt>) -> Self {
        Self {
            credentials: opts.credentials.as_ref(),
            sources: opts.key_sources.iter(),
            halt,
            mkb,
        }
    }

    fn check_stop(&self) -> std::result::Result<(), SupplyStopped> {
        match &self.halt {
            Some(halt) => halt.check().map_err(|_| SupplyStopped),
            None => Ok(()),
        }
    }
}

impl freemkv_unlock::HostCertSupply for ScanCertSupply<'_> {
    fn next_source(
        &mut self,
    ) -> std::result::Result<Option<Vec<freemkv_unlock::HostCert>>, SupplyStopped> {
        self.check_stop()?;
        if let Some(c) = self.credentials.take() {
            return Ok(Some(crate::unlock_bridge::map_host_certs(&c.host_certs)));
        }
        let Some(source) = self.sources.next() else {
            return Ok(None);
        };
        let certs = match source.host_certs_with_halt(None, self.halt.as_ref()) {
            Ok(certs) => certs,
            Err(Error::Halted) => return Err(SupplyStopped),
            Err(e) => {
                tracing::warn!(
                    target: "freemkv::disc",
                    phase = "host_cert_source_failed",
                    source = source.label(),
                    error_code = e.code(),
                    "a key source could not give its host certificates"
                );
                Vec::new()
            }
        };
        // A source on the default method has no token to watch.
        self.check_stop()?;
        tracing::debug!(
            target: "freemkv::disc",
            phase = "host_cert_source",
            source = source.label(),
            certs = certs.len(),
            "asked a key source for host certificates"
        );
        Ok(Some(crate::unlock_bridge::map_host_certs(&certs)))
    }

    fn is_revoked(&self, host_id: &[u8; 6]) -> bool {
        crate::aacs::mkb::host_is_revoked(self.mkb, host_id)
    }
}

/// A successful cert-route step: a handshake result, or a firmware unlocker's claim.
enum CertRoute {
    Handshake(HandshakeResult),
    FirmwareUnlocked,
}

// Runs the host-certificate handshake over the scan's certificate sources.
fn authenticate(
    session: &mut crate::drive::Drive,
    opts: &ScanOptions,
    mkb: &[u8],
) -> std::result::Result<HandshakeResult, CertRouteFailure> {
    let mut supply = ScanCertSupply::new(opts, mkb, session.token().cloned());
    let unlocked = crate::unlock_bridge::run_cert_route(session, &mut supply)?;
    Ok(HandshakeResult {
        volume_id: unlocked.vid.ok_or(CertRouteFailure::VidUnavailable)?,
        read_data_key: unlocked.bus_key,
        // The generic `Unlocked` contract carries no bus-key error code.
        read_data_key_err: None,
        // The cert route never unlocks the drive; a firmware unlock arrives via the OEM VID.
        drive_unlocked: false,
    })
}

// The Error the scan records for a failed cert route. A login that could not start says
// nothing about the certificates: what is missing is the bus key (E7025). A drive that answers
// the login with a certificate we cannot use, on a UHD (`version` 2), needs an unlock we do not
// have for it: E7016, not a faulty certificate.
fn cert_route_error(failure: CertRouteFailure, version: u8) -> Error {
    match failure {
        CertRouteFailure::DriveCertInvalid if version >= aacs::mkb::AACS_MAJOR_UHD => {
            Error::AacsRawReadUnsupported
        }
        CertRouteFailure::NoHostCert => Error::AacsNoHostCert {
            path: "<no host cert>".into(),
        },
        CertRouteFailure::NoUsableHostCert => Error::AacsNoUsableHostCert,
        CertRouteFailure::HostCertRejected => Error::AacsHostCertRejected,
        CertRouteFailure::DriveCertInvalid => Error::AacsCertVerify,
        CertRouteFailure::VidUnavailable => Error::AacsVidUnavailable,
        CertRouteFailure::DriveIncompatible => Error::AacsDriveIncompatible,
        CertRouteFailure::Stopped => Error::Halted,
        // `DriveFault`, `Transport`, and a reason this crate does not know.
        _ => Error::AacsBusKeyUnavailable,
    }
}

// The scan's one bus step (§2.3), shared by AACS and CSS: the op token is checked before
// and after, ahead of any result mapping; the Drive's `Liveness` is busy throughout, as
// it spans the first keydb parse for the host certificates (ST4-2).
pub(super) fn bus_step_guard<T>(
    session: &mut crate::drive::Drive,
    step: impl FnOnce(&mut crate::drive::Drive) -> T,
) -> Result<T> {
    let _busy = session.progress().map(crate::halt::Liveness::busy);
    session.check_token()?;
    let r = step(session);
    session.check_token()?;
    Ok(r)
}

// The AACS bus step of a live scan, run after the AACS files are captured. A Stop during
// the AKE is `Halted`. A transport fault is a failed handshake (as in 1.7), for a key source
// may still supply the key, unless the drive no longer answers: a dead bus ends the scan.
pub(super) fn aacs_bus_step(
    session: &mut crate::drive::Drive,
    opts: &ScanOptions,
    cap: &AacsCapture,
) -> Result<BusOutcome> {
    let t0 = std::time::Instant::now();
    session.begin_session();
    let r = bus_step_guard(session, |s| Disc::do_handshake_cert(s, opts, &cap.mkb))?;
    tracing::info!(
        target: "freemkv::scan",
        phase = "do_handshake",
        ok = matches!(r, Ok(CertRoute::Handshake(_))),
        elapsed_ms = t0.elapsed().as_millis() as u64,
        "end"
    );
    match r {
        Ok(CertRoute::Handshake(h)) => Ok(BusOutcome::Handshake(h)),
        Ok(CertRoute::FirmwareUnlocked) => Ok(BusOutcome::FirmwareUnlocked),
        Err(CertRouteFailure::Stopped) => Err(Error::Halted),
        Err(CertRouteFailure::Transport) => {
            super::scan_reads::check_answers(session)?;
            tracing::warn!(
                target: "freemkv::disc",
                phase = "cert_handshake_transport_fault",
                "AACS cert handshake hit a transport fault; continuing without its Volume ID — a key source may still supply this disc's key."
            );
            // The drive never judged the certificate: `aacs_verdict` records this as a missing
            // bus key (E7025), not as a rejected certificate.
            Ok(BusOutcome::Failed(
                crate::unlock_bridge::unlock_transport_error(),
            ))
        }
        Err(reason) => {
            tracing::info!(
                target: "freemkv::disc",
                phase = "cert_handshake_outcome",
                ?reason,
                "AACS cert handshake produced no VID; a key source may still supply this disc's key."
            );
            Ok(BusOutcome::Failed(cert_route_error(reason, cap.version)))
        }
    }
}

impl Disc {
    // VID acquisition: the OEM VID stashed at init, else nothing for a firmware-claimed
    // drive, else the cert route, the only one that asks the key sources for certificates.
    fn do_handshake_cert(
        session: &mut crate::drive::Drive,
        opts: &ScanOptions,
        mkb: &[u8],
    ) -> std::result::Result<CertRoute, CertRouteFailure> {
        // OEM VID shortcut: the unlocker matched and unlocked the drive at init, so it
        // serves clear content (credited as `drive_unlocked`); no bus key comes with it.
        if let Some(volume_id) = session.oem_vid() {
            tracing::debug!(
                target: "freemkv::disc",
                phase = "oem_vid_ok",
                "Volume ID supplied by the drive unlocker at init; skipping the AACS host-certificate handshake."
            );
            return Ok(CertRoute::Handshake(HandshakeResult {
                volume_id,
                read_data_key: None,
                read_data_key_err: None,
                drive_unlocked: true,
            }));
        }
        // A firmware-claimed drive with no VID stays that way: the cert route's REPORT
        // KEY AGID cycle would poison it (see the guard test).
        if let Some(unlocker) = session.unlocked_by() {
            tracing::debug!(
                target: "freemkv::disc",
                phase = "firmware_unlocked_no_vid",
                unlocker,
                "Drive claimed by a firmware unlocker with no Volume ID; not running the AACS cert handshake — a key source may supply the key."
            );
            return Ok(CertRoute::FirmwareUnlocked);
        }
        tracing::debug!(
            target: "freemkv::disc",
            phase = "oem_vid_none",
            "No firmware unlocker claimed the drive; running the AACS host-certificate handshake."
        );
        authenticate(session, opts, mkb).map(CertRoute::Handshake)
    }
}

#[cfg(test)]
#[path = "encrypt_tests.rs"]
mod tests;
