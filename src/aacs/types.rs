//! The AACS value types: the keys from the `aacs` crate, and the host certificate of a drive login.

pub use ::aacs::types::{DeviceKey, MediaKey, MediaSerial, ProcessingKey, UnitKey, Vid, Vuk};

/// Host certificate + private key for AACS SCSI authentication.
#[derive(Clone)]
pub struct HostCert {
    /// AACS 1.0 host private key, 20 bytes (AACS 2.0 uses `private_key_v2`).
    pub private_key: [u8; 20],
    /// AACS 1.0 host certificate, 92 bytes (AACS 2.0 uses `certificate_v2`).
    pub certificate: Vec<u8>,
    /// AACS 2.0 host private key (P-256, 32 bytes). None for AACS 1.0 only.
    pub private_key_v2: Option<[u8; 32]>,
    /// AACS 2.0 host certificate (type 0x11). None for AACS 1.0 only.
    pub certificate_v2: Option<Vec<u8>>,
}

// Redacting: a derived `Debug` would print key bytes. See `redaction_tests`.
impl std::fmt::Debug for HostCert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostCert")
            .field("private_key", &"<redacted>")
            .field("certificate_len", &self.certificate.len())
            .field("private_key_v2", &self.private_key_v2.map(|_| "<redacted>"))
            .field(
                "certificate_v2_len",
                &self.certificate_v2.as_ref().map(|c| c.len()),
            )
            .finish()
    }
}

#[cfg(test)]
#[path = "types_redaction_tests.rs"]
mod redaction_tests;
