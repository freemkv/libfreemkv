//! What callers ask of a scanned `Disc`: keys, content ranges, bus route and AACS inputs.

use super::stream_scan::merged_extents;
use super::{BusRoute, ContentFormat, Disc, DiscFormat, DiscTitle, encrypt};
use crate::error::{Error, Result};
use crate::sector::SectorSource;

impl Disc {
    /// Sector count for a whole-disc image read (`disc:// → iso://` / raw
    /// image), validated non-zero.
    ///
    /// `capacity_sectors` is 0 only when READ CAPACITY failed on every retry
    /// (see `read_capacity_retrying`). Imaging paths size their
    /// read domain through this accessor so that empty case is a hard
    /// [`Error::EmptyImage`], not a silent 0-byte ISO reported as success;
    /// scan/identify/MKV paths read the field directly and stay lenient.
    pub fn image_read_sectors(&self) -> Result<u32> {
        if self.capacity_sectors == 0 {
            return Err(Error::EmptyImage);
        }
        Ok(self.capacity_sectors)
    }

    /// The disc's own decryption keys: CSS, or `None`. AACS keys come only from a
    /// [`KeyRing`](crate::keys::KeyRing) (KU §2.2), so an AACS disc is `None`; a DVD is CSS,
    /// whatever AACS folder it carries.
    pub(crate) fn decrypt_keys(&self) -> crate::decrypt::DecryptKeys {
        if self.aacs.is_some() && self.content_format != ContentFormat::DvdPs {
            crate::decrypt::DecryptKeys::None
        } else if let Some(ref css) = self.css {
            crate::decrypt::DecryptKeys::Css {
                title_key: css.title_key,
            }
        } else {
            crate::decrypt::DecryptKeys::None
        }
    }

    /// The scanned titles' encrypted content as a sorted, merged, disjoint set
    /// of `(start_lba, sector_count)` ranges — the union of every title's
    /// stream extents. Covers kept titles ONLY: stream files no title plays
    /// are absent, so this is not a whole-disc map (the live drive's bus gate
    /// also covers every `/BDMV/STREAM` file). Empty when no titles parsed.
    pub fn encrypted_content_ranges(&self) -> Vec<(u32, u32)> {
        merged_extents(self.titles.iter().flat_map(|t| &t.extents))
    }

    /// `n_decl` (KU design §2.3 step 3): the CPS units the disc's title-key file
    /// DECLARES, parsed by [`crate::aacs::inf::parse_title_keys`] (BD/UHD
    /// `Unit_Key_RO.inf` or HD DVD VTKF). `None` when absent or unparseable (fails closed).
    pub(crate) fn declared_cps_units(&self) -> Option<usize> {
        use crate::aacs::mkb::AacsVersion;
        let aacs = self.aacs.as_ref()?;
        let version = AacsVersion::from_major(aacs.version);
        // KS-14 [BD] §3.9.3: "Num_of_CPS_Unit field (16 bits) indicates the number of CPS
        // Units on the disc" — the declared count, never the number of keys held. K-8: an
        // HD DVD VTKF counts too, through `parse_title_keys` (KS-27, evidence).
        let ukf = crate::aacs::inf::parse_title_keys(&aacs.uk_ro, version)?;
        Some(ukf.encrypted_keys.len())
    }

    // The 40-hex AACS disc id (SHA1 of Unit_Key_RO.inf, no 0x prefix), derived from that file when
    // none was captured (KA9); empty without either. Names the disc in an Error::NoDiscKey.
    pub(crate) fn aacs_disc_hash(&self) -> String {
        crate::hex::strip_hex_prefix(&self.media_id().disc_hash).to_string()
    }

    /// The unlocker matrix for this scanned disc on `drive`: each REGISTERED
    /// unlocker's name + whether it actually **did work this rip** — i.e. ran
    /// and accomplished its job, NOT merely "matched the disc kind".
    /// Registry-driven names so the CLI and autorip render an identical
    /// report. On a drive taken by a firmware route the AACS host-cert unlocker
    /// never runs, so it reports `no`; a *stock* drive on the cert route instead
    /// reports `LD: no, AACS: yes` — the real diagnostic.
    pub fn unlocker_matrix(&self, drive: &crate::Drive) -> Vec<(&'static str, bool)> {
        crate::unlock_bridge::unlocker_routes()
            .into_iter()
            .map(|(name, route)| (name, self.route_did_work(route, drive)))
            .collect()
    }

    /// The route that removed this disc's bus barrier on `drive`: the first
    /// unlocker in the [`unlocker_matrix`](Self::unlocker_matrix) that did
    /// work, or `None` when none did.
    pub fn bus_route(&self, drive: &crate::Drive) -> Option<BusRoute> {
        crate::unlock_bridge::unlocker_routes()
            .into_iter()
            .map(|(_, route)| route)
            .find(|route| self.route_did_work(*route, drive))
    }

    // Whether `route` did work for this disc, from what init and scan recorded.
    fn route_did_work(&self, route: BusRoute, drive: &crate::Drive) -> bool {
        match route {
            // Only a firmware unlocker sets `unlocked_by` (at init), and it removes
            // bus encryption AT THE DRIVE — clear content, no host cert.
            BusRoute::Firmware(name) => drive.unlocked_by() == Some(name),
            // Did work only when NO firmware route ran, its handshake yielded a VID,
            // and no handshake error stands.
            BusRoute::HostCert => {
                self.aacs_volume_id().is_some()
                    && drive.unlocked_by().is_none()
                    && self
                        .aacs_error
                        .as_ref()
                        .is_none_or(|e| encrypt::handshake_class_error(e).is_none())
            }
            // The scan's CSS bus-auth, as the drive answered it. A DVD without it may still rip:
            // an unscrambled disc needs none.
            BusRoute::CssAuth => self.format == DiscFormat::Dvd && drive.css_unlocked(),
        }
    }

    /// The public AACS inputs for this disc, for a [`crate::KeySource`] to look
    /// a key up. `None` when the disc carries no AACS state (unencrypted, CSS,
    /// or AACS inputs not captured at scan). Contains no secrets — just disc
    /// identity plus the on-disc AACS structures.
    pub fn inputs(&self) -> Option<crate::keysource::DiscInputs> {
        self.aacs.as_ref().map(|a| crate::keysource::DiscInputs {
            disc_hash: a.disc_hash.clone(),
            volume_id: a.volume_id,
            version: a.version,
            mkb: a.mkb.clone(),
            unit_key_ro: a.uk_ro.clone(),
            // Content samples need the disc reader, which scan does not retain;
            // the caller fills these for sources that validate against ciphertext.
            samples: Vec::new(),
            // Human title: prefer the UDF/ISO volume identifier, fall back to the
            // BDMV display name. Identity only — a key service may catalog it.
            volume_label: {
                let v = self.volume_id.trim();
                if v.is_empty() {
                    self.meta_title.clone()
                } else {
                    Some(v.to_string())
                }
            },
        })
    }

    /// [`Self::inputs`] with `samples` filled: up to `n` encrypted units read via
    /// `reader` from the main feature, so a key source's answer can be validated
    /// against real ciphertext. `None` for a disc with no AACS inputs. A Stop or a lost drive
    /// leaves `samples` short or empty with no error (see
    /// [`read_encrypted_units`](crate::keysource::read_encrypted_units)).
    pub fn inputs_with_samples(
        &self,
        reader: &mut dyn SectorSource,
        n: usize,
    ) -> Option<crate::keysource::DiscInputs> {
        let mut inputs = self.inputs()?;
        inputs.samples = self.content_samples(reader, n);
        Some(inputs)
    }

    // Encrypted sample units from the main feature (see `main_title`).
    pub(crate) fn content_samples(&self, reader: &mut dyn SectorSource, n: usize) -> Vec<Vec<u8>> {
        self.main_title()
            .map(|t| crate::keysource::read_encrypted_units(reader, t, n))
            .unwrap_or_default()
    }

    // The LARGEST title that HAS video (skips size-inflated streamless decoys on
    // some obfuscated UHDs); the largest title outright when none has video.
    pub(crate) fn main_title(&self) -> Option<&DiscTitle> {
        self.titles
            .iter()
            .filter(|t| t.has_probable_video())
            .max_by_key(|t| t.size_bytes)
            .or_else(|| self.titles.iter().max_by_key(|t| t.size_bytes))
    }
}
