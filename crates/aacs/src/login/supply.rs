//! What the certificate route asks its caller for, and how it says why it failed.

use crate::types::HostCert;

/// Gives the certificate route its candidates, one key source at a time. A source is
/// asked only when the ones before it did not open the drive.
pub trait HostCertSupply {
    /// The next source's certificates, best first (empty when it has none); `None` when
    /// no source is left.
    fn next_source(&mut self) -> Result<Option<Vec<HostCert>>, SupplyStopped>;

    /// Whether the disc's Host Revocation List names this host. The drive may hold a
    /// newer list, so `false` promises nothing.
    fn is_revoked(&self, _host_id: &[u8; 6]) -> bool {
        false
    }
}

/// The caller's Stop ended the wait for a source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SupplyStopped;

/// Why a [`Login`](super::Login) did not open the drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CertRouteFailure {
    /// No source gave a certificate.
    NoHostCert,
    /// Certificates were given, but all failed the host-side checks; the drive saw none.
    NoUsableHostCert,
    /// No certificate tried opened the drive: it refused them, or the login failed after that.
    HostCertRejected,
    /// The drive's own certificate failed, so no host certificate can help.
    DriveCertInvalid,
    /// The login could not start: the drive gave no AGID.
    DriveFault,
    /// The drive refused the login because this disc's format is incompatible with it
    /// (ILLEGAL REQUEST / incompatible-format on AGID allocation) — typically a UHD
    /// (AACS 2.0) disc in an AACS 1.0 Blu-ray drive. No host certificate can change it;
    /// this disc needs a UHD-capable drive or a firmware unlocker.
    DriveIncompatible,
    /// The login worked, but the drive gave no Volume ID.
    VidUnavailable,
    /// The caller's Stop ended the route.
    Stopped,
    /// The bus is dead: stop using this drive session.
    Transport,
}
