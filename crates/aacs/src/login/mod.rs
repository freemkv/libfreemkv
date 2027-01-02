//! The host certificate login of a Blu-ray, UHD or HD DVD drive: it gives the Volume ID and, on a
//! drive that encrypts what it sends, the read data key.
//!
//! The caller brings the certificates, and sends the commands through [`ScsiTransport`].

mod disc;
mod error;
pub(crate) mod handshake;
mod scsi;
mod supply;

pub use disc::DiscKind;
#[cfg(any(test, feature = "test-util"))]
pub use handshake::test_util;
pub use handshake::{
    aacs1_host_cert_fault, aacs1_keypair_matches, bus_encryption_capable, drive_certificate,
};
pub use scsi::{DataDirection, ScsiError, ScsiResult, ScsiTransport};
pub use supply::{CertRouteFailure, HostCertSupply, SupplyStopped};

use crate::types::HostCert;

/// What a login gives. Both are wiped on drop.
#[derive(Clone, Default, zeroize::ZeroizeOnDrop)]
pub struct Unlocked {
    /// The Volume ID.
    pub vid: Option<[u8; 16]>,
    /// The read data key, for the bus encryption of a UHD drive. `None` when the drive has none,
    /// and also when it did not hand it over: then the sectors of a bus-encrypted disc stay
    /// encrypted, and the log says why.
    pub bus_key: Option<[u8; 16]>,
}

// Hand-written, REDACTING Debug: `bus_key`/`vid` are key material that must never reach a log
// in plaintext; presence (Some/None) stays observable.
impl std::fmt::Debug for Unlocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unlocked")
            .field("vid", &self.vid.map(|_| "[redacted]"))
            .field("bus_key", &self.bus_key.map(|_| "[redacted]"))
            .finish()
    }
}

/// The host certificate login. It accepts only a drive whose certificate the AACS authority
/// signed.
#[derive(Default)]
pub struct Login {
    disc: DiscKind,
    // A made-up authority for tests, as no test can sign for the real one.
    #[cfg(any(test, feature = "test-util"))]
    test_v1_anchor: Option<([u8; 20], [u8; 20])>,
}

impl Login {
    /// A login that trusts the AACS authority.
    pub fn new() -> Self {
        Login::default()
    }

    /// The kind of disc in the drive; a Blu-ray or UHD unless you say so here.
    pub fn disc(mut self, kind: DiscKind) -> Self {
        self.disc = kind;
        self
    }

    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn with_test_v1_anchor(mut self, la_x: [u8; 20], la_y: [u8; 20]) -> Self {
        self.test_v1_anchor = Some((la_x, la_y));
        self
    }

    /// Logs in with the first of `host_certs` that works. At most three reach the drive, a second
    /// apart, as more can hang it. A certificate without the authority's signature is sent too;
    /// [`Login::unlock_from`] holds it back.
    pub fn unlock(
        &self,
        scsi: &mut dyn ScsiTransport,
        host_certs: &[HostCert],
    ) -> Result<Unlocked, CertRouteFailure> {
        if host_certs.is_empty() {
            return Err(CertRouteFailure::NoHostCert);
        }
        let scsi = &mut disc::WithKind {
            scsi,
            kind: self.disc,
        };
        #[cfg(any(test, feature = "test-util"))]
        if let Some((ax, ay)) = &self.test_v1_anchor {
            // allow_p256 = false keeps the native 2.0 path off, so its anchor is never read.
            return handshake::run_cert_handshake_with_anchors(
                scsi,
                host_certs,
                (ax, ay),
                (&[0u8; 32], &[0u8; 32]),
                false,
            )
            .map(unlocked);
        }
        handshake::run_cert_handshake(scsi, host_certs).map(unlocked)
    }

    /// Logs in with certificates from `supply`. Each source is asked only when the ones before
    /// it did not open the drive, and gives one certificate: the best of those that pass
    /// every host-side check. At most three reach the drive. The caller has established
    /// that the disc is AACS.
    pub fn unlock_from(
        &self,
        scsi: &mut dyn ScsiTransport,
        supply: &mut dyn HostCertSupply,
    ) -> Result<Unlocked, CertRouteFailure> {
        let scsi = &mut disc::WithKind {
            scsi,
            kind: self.disc,
        };
        #[cfg(any(test, feature = "test-util"))]
        if let Some((ax, ay)) = &self.test_v1_anchor {
            return handshake::run_cert_route_with_anchors(
                scsi,
                supply,
                (ax, ay),
                (&[0u8; 32], &[0u8; 32]),
                false,
            )
            .map(unlocked);
        }
        handshake::run_cert_route(scsi, supply).map(unlocked)
    }

    /// The Pre-recorded Media Serial Number of a pressed disc, which few discs have. It logs
    /// in once more, so call it only for a report, never for a scan or a rip. `None`: the disc
    /// has none, the drive gives none that can be trusted, or no certificate of `supply` opened
    /// the drive. An error is a dead bus or a Stop. The number identifies one copy of a disc: do
    /// not log it.
    pub fn read_media_serial(
        &self,
        scsi: &mut dyn ScsiTransport,
        supply: &mut dyn HostCertSupply,
    ) -> Result<Option<[u8; 16]>, CertRouteFailure> {
        let scsi = &mut disc::WithKind {
            scsi,
            kind: self.disc,
        };
        #[cfg(any(test, feature = "test-util"))]
        if let Some((ax, ay)) = &self.test_v1_anchor {
            return handshake::read_media_serial(scsi, supply, (ax, ay));
        }
        handshake::read_media_serial(scsi, supply, handshake::AACS_LA)
    }
}

fn unlocked(h: handshake::CertHandshake) -> Unlocked {
    // A UHD disc whose bus-key fetch the drive refused (non-transport) has no
    // read_data_key but its error code; without this line it would look like an
    // AACS 1.0 disc.
    if h.read_data_key.is_none()
        && let Some(code) = h.read_data_key_err
    {
        tracing::info!(
            target: "freemkv::disc",
            phase = "read_data_key_dropped",
            error_code = code,
            "AACS auth + VID succeeded but the drive served no read_data_key (bus key); \
             unlock reports bus_key: None"
        );
    }
    Unlocked {
        vid: Some(h.volume_id),
        bus_key: h.read_data_key,
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
