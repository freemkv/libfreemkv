//! What the AACS files of a disc say about it, for a report such as `freemkv info`. A scan or a
//! rip calls none of this.

use super::encrypt::{ScanCertSupply, bus_step_guard};
use super::{Disc, DiscFormat, ScanOptions};
use crate::aacs::cci::{BasicCci, parse_cps_unit_usage};
use crate::aacs::mkb::{AacsVersion, RevocationList, drive_revocation_list, host_revocation_list};
use crate::aacs::{AacsRole, MediaSerial, inf, read_first, role_paths};
use crate::drive::Drive;
use crate::keys::evidence::fatal_read_of;
use crate::sector::SectorSource;

/// More CPS units than any disc has: each costs a file read.
const MAX_UNITS: usize = 1000;

/// What the AACS files of a disc say about it. `None` is "not on this disc, or unknown".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AacsFacts {
    /// The copy control flags by CPS unit number; `None` for one whose flags cannot be read,
    /// which is every unit of an AACS 2 disc.
    pub copy_flags: Vec<(u32, Option<BasicCci>)>,
    /// The ID of the content certificate. That of an AACS 2 disc is read where players look for it,
    /// as no layout of its certificate is published.
    pub content_cert_id: Option<[u8; 6]>,
    /// The SHA-1 of the disc's BD-J root certificate; `None` for AACS 2, which has another hash.
    pub bdj_root_hash: Option<[u8; 20]>,
    /// The hosts (player programs) that a drive must refuse.
    pub revoked_hosts: Option<RevocationList>,
    /// The drives that a host must refuse.
    pub revoked_drives: Option<RevocationList>,
}

impl Disc {
    /// Read [`AacsFacts`] from the disc's AACS files. `None` for a disc without AACS; a file
    /// that cannot be read leaves its facts out.
    pub fn aacs_facts(&self, reader: &mut dyn SectorSource) -> Option<AacsFacts> {
        let state = self.aacs.as_ref()?;
        let mut facts = AacsFacts {
            revoked_hosts: host_revocation_list(&state.mkb),
            revoked_drives: drive_revocation_list(&state.mkb),
            ..Default::default()
        };
        let Ok(udf_fs) = crate::udf::read_filesystem(reader) else {
            return Some(facts);
        };
        let cert = read_first(&role_paths(&udf_fs, AacsRole::ContentCert), |p| {
            Ok(udf_fs.read_file(reader, p)?)
        });
        if let Some(cert) = cert.ok().as_deref().and_then(inf::parse_content_cert) {
            facts.content_cert_id = Some(cert.id);
            // An HD DVD has no BD-J, and its certificate another section here.
            facts.bdj_root_hash = cert
                .bdj_root_hash
                .filter(|_| self.format != DiscFormat::HdDvd);
        }

        let mut units: Vec<(u32, &str)> = udf_fs
            .find_dir("/AACS")
            .into_iter()
            .flat_map(|dir| &dir.entries)
            .filter(|e| !e.is_dir)
            .filter_map(|e| Some((cps_unit(&e.name)?, e.name.as_str())))
            .collect();
        units.sort_unstable();
        units.truncate(MAX_UNITS);
        for (unit, name) in units {
            let copies = [format!("/AACS/{name}"), format!("/AACS/DUPLICATE/{name}")];
            // The Basic CCI lies in the first sector (`[BD]` §3.9.4).
            let file = read_first(&copies, |p| {
                Ok(udf_fs.read_file_prefix(reader, p, crate::consts::SECTOR_BYTES)?)
            });
            if file.as_ref().is_err_and(|e| fatal_read_of(reader, e)) {
                break;
            }
            let version = AacsVersion::from_major(state.version);
            let flags = file.ok().and_then(|f| parse_cps_unit_usage(&f, version));
            facts.copy_flags.push((unit, flags));
        }
        Some(facts)
    }

    /// The Pre-recorded Media Serial Number, which few discs have, from the drive this disc was
    /// scanned in. It takes an AACS login of its own, with the certificates of `opts`, so ask
    /// last: what is read after it has lost the scan's session. `None` when there is no
    /// number, or the scan did not log in to the drive. Show it to the user only: it can
    /// identify one copy of a disc.
    pub fn read_media_serial(&self, drive: &mut Drive, opts: &ScanOptions) -> Option<MediaSerial> {
        let state = self.aacs.as_ref()?;
        let logged_in = state.volume_id != [0; 16]
            && drive.oem_vid().is_none()
            && drive.unlocked_by().is_none();
        if !logged_in {
            return None;
        }
        let mut supply = ScanCertSupply::new(opts, &state.mkb, drive.token().cloned());
        drive.begin_session();
        let read = |d: &mut Drive| crate::unlock_bridge::read_media_serial(d, &mut supply);
        let number = bus_step_guard(drive, read).ok()?.ok()?;
        number.map(MediaSerial)
    }
}

// The number of a CPS Unit Usage File, `CPSUnitNNNNN.cci` with five digits (`[BD]` §3.9.4).
fn cps_unit(name: &str) -> Option<u32> {
    let name = name.to_ascii_lowercase();
    let digits = name.strip_prefix("cpsunit")?.strip_suffix(".cci")?;
    let five = digits.len() == 5 && digits.bytes().all(|b| b.is_ascii_digit());
    five.then(|| digits.parse().ok())?
}

#[cfg(test)]
#[path = "aacs_facts_tests.rs"]
mod tests;
