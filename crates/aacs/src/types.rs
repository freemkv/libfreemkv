//! AACS key types shared across the modules. They carry no parsing logic, and their `Debug` hides
//! the key bytes.

/// A device key for MKB subset-difference tree processing.
#[derive(Clone)]
pub struct DeviceKey {
    /// The key.
    pub key: [u8; 16],
    /// The device node: the low 16 bits of the device number.
    pub node: u16,
    /// The `uv` number of the subset difference that the key stands for.
    pub uv: u32,
    /// How many low bits the `u` mask leaves out.
    pub u_mask_shift: u8,
}

/// Volume ID (16 bytes) — read from the disc via the SCSI handshake / OEM path.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Vid(pub [u8; 16]);

/// Pre-recorded Media Serial Number (`[C]` §4.5, `[BD]` §3.6). It can identify one copy of a
/// disc: show it to its owner only, never log or send it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct MediaSerial(pub [u8; 16]);

/// Media Key (Km, 16 bytes) — the MKB-scoped key derived from device keys.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct MediaKey(pub [u8; 16]);

/// Volume Unique Key (VUK / Kvu, 16 bytes) — derived from `MediaKey` + `Vid`,
/// decrypts the per-disc encrypted title keys in `Unit_Key_RO.inf`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Vuk(pub [u8; 16]);

/// Processing Key (Kp, 16 bytes) — an MKB Subset-Difference key that yields the
/// Media Key. One that is known already, or the
/// one a device key gives at its matching node.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ProcessingKey(pub [u8; 16]);

/// One decrypted per-CPS-unit AACS title key.
///
/// `idx` is the place of the key in the disc's key file, from 0, not the number of its CPS unit,
/// which [`super::inf::UnitKeyFile`] has.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct UnitKey {
    /// The place of the key in the key file, from 0.
    pub idx: u32,
    /// The key.
    pub key: [u8; 16],
    /// AACS 2.1 (FMTS) forensic **index** tag (see [`crate::segment`]).
    ///
    /// `0` = ordinary (non-forensic) content — the value for every 1.0 / 2.0
    /// key and for the bulk of a 2.1 title. `1..=32` = a forensic index key that
    /// decrypts the `IndividualSegment.tbl` segments tagged with that same index.
    /// This is the per-segment index (1..32), NOT the AACS 2.1 Media Key Variant
    /// (the 65536-value device selector), which is a separate MKB-layer concern.
    pub index_number: u8,
}

impl UnitKey {
    /// An ordinary (non-forensic) unit key: `index_number == 0`. The value
    /// for every AACS 1.0 / 2.0 key and the bulk of a 2.1 title.
    pub const fn new(idx: u32, key: [u8; 16]) -> Self {
        Self {
            idx,
            key,
            index_number: 0,
        }
    }

    /// A forensic index key: `index_number` in `1..=32`, decrypting the
    /// `IndividualSegment.tbl` segments tagged with that index.
    pub const fn forensic(idx: u32, key: [u8; 16], index_number: u8) -> Self {
        Self {
            idx,
            key,
            index_number,
        }
    }
}

/// Host certificate + private key for the login of an AACS drive ([`login`](crate::login)).
/// The private keys are wiped on drop; the certificates are public, the drive gets them in clear.
#[derive(Clone, zeroize::ZeroizeOnDrop)]
pub struct HostCert {
    /// AACS 1.0 host private key, 20 bytes (AACS 2.0 uses `private_key_v2`).
    pub private_key: [u8; 20],
    /// AACS 1.0 host certificate, 92 bytes (AACS 2.0 uses `certificate_v2`).
    #[zeroize(skip)]
    pub certificate: Vec<u8>,
    /// AACS 2.0 host private key (P-256, 32 bytes). None for AACS 1.0 only.
    pub private_key_v2: Option<[u8; 32]>,
    /// AACS 2.0 host certificate (type 0x11). None for AACS 1.0 only.
    #[zeroize(skip)]
    pub certificate_v2: Option<Vec<u8>>,
}

// No `Debug` prints a key.

macro_rules! redacted {
    ($($name:ident)*) => {$(
        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($name), "(<redacted>)"))
            }
        }
    )*};
}
redacted!(Vid MediaSerial MediaKey Vuk ProcessingKey);

impl std::fmt::Debug for DeviceKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceKey")
            .field("key", &"<redacted>")
            .field("node", &self.node)
            .field("uv", &self.uv)
            .field("u_mask_shift", &self.u_mask_shift)
            .finish()
    }
}

// The service that gives certificates out forbids to log them: their lengths only.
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

impl std::fmt::Debug for UnitKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitKey")
            .field("idx", &self.idx)
            .field("key", &"<redacted>")
            .field("index_number", &self.index_number)
            .finish()
    }
}

#[cfg(test)]
#[path = "types_redaction_tests.rs"]
mod redaction_tests;
