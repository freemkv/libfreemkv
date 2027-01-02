//! AACS key types shared across the modules. They carry no parsing logic, and their `Debug` hides
//! the key bytes.

/// A device key for MKB subset-difference tree processing.
#[derive(Clone)]
pub struct DeviceKey {
    pub key: [u8; 16],
    pub node: u16,
    pub uv: u32,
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
/// Media Key. A leaked/precomputed PK in the keydb, or the intermediate PK a
/// device-key walk derives at its matching SD node.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ProcessingKey(pub [u8; 16]);

/// One decrypted per-CPS-unit AACS title key.
///
/// `idx` is the POSITIONAL index of the encrypted title key within the slice
/// handed to the VUK→UK step (i.e. its order in `Unit_Key_RO.inf`'s key-storage
/// area). The CPS-unit *number* association is a higher-level concern owned by
/// [`super::inf::parse_unit_key_ro`], which pairs each positional key with its
/// declared CPS unit; this primitive only does the AES, so it surfaces position.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct UnitKey {
    pub idx: u32,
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

// ── Redacting `Debug` impls: types above carry AACS secrets; derived `Debug`
// would leak key bytes via `debug!`/panics. These print only non-secret shape,
// kept (not omitted) since used in `assert_eq!`. See `redaction_tests`.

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

impl std::fmt::Debug for Vid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Vid(<redacted>)")
    }
}

impl std::fmt::Debug for MediaSerial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MediaSerial(<redacted>)")
    }
}

impl std::fmt::Debug for MediaKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MediaKey(<redacted>)")
    }
}

impl std::fmt::Debug for Vuk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Vuk(<redacted>)")
    }
}

impl std::fmt::Debug for ProcessingKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProcessingKey(<redacted>)")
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
