use super::*;
use crate::Result;
use crate::aacs::cci::CopyControl;
use crate::disc::{AacsState, ContentFormat, DiscRegion};
use crate::test_util::{BdFile, MemSource, aacs_state, encrypted_bd_image};

const VID: [u8; 16] = [0x5A; 16];

fn disc(aacs: Option<AacsState>) -> Disc {
    Disc {
        volume_id: String::new(),
        meta_title: None,
        format: DiscFormat::BluRay,
        capacity_sectors: 0,
        capacity_bytes: 0,
        layers: 1,
        titles: Vec::new(),
        region: DiscRegion::Free,
        encrypted: aacs.is_some(),
        aacs,
        css: None,
        aacs_error: None,
        css_error: None,
        layer_map: None,
        content_format: ContentFormat::BdTs,
    }
}

/// An image holding `files`, each of at most 6144 bytes (one aligned unit), and a clip.
fn image(files: &[(&str, Vec<u8>)]) -> MemSource {
    let mut specs: Vec<BdFile> = files.iter().map(|f| BdFile::new(f.0, 3, None)).collect();
    specs.push(BdFile::new("BDMV/STREAM/00001.m2ts", 3, None)); // no disc image without BDMV
    let mut img = encrypted_bd_image(&specs, &[0xAB; 64]);
    for ((_, bytes), (lba, _)) in files.iter().zip(&img.files) {
        let at = *lba as usize * 2048;
        img.image[at..at + 3 * 2048].fill(0);
        img.image[at..at + bytes.len()].copy_from_slice(bytes);
    }
    MemSource::new(img.image)
}

/// A usage file whose Basic CCI starts with `flags`.
fn usage_file(flags: [u8; 2]) -> Vec<u8> {
    let mut f = vec![0u8; 2048];
    f[1] = 1;
    f[16..24].copy_from_slice(&[1, 1, 1, 0, 0, 0x84, flags[0], flags[1]]);
    f
}

fn cert() -> Vec<u8> {
    let mut c = vec![0u8; 88];
    c[14..20].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
    (c[25], c[67]) = (62, 1);
    c[46..66].fill(0xB7);
    c
}

/// An MKB of version 68 whose lists name one host and no drive.
fn mkb() -> Vec<u8> {
    let mut m = vec![0x10, 0, 0, 12, 0, 4, 0x10, 3, 0, 0, 0, 68];
    m.extend([0x20, 0, 0, 52, 0, 0, 0, 0, 0, 0, 0, 0]);
    m.extend([0xFF; 40]);
    m.extend([0x21, 0, 0, 60, 0, 0, 0, 1, 0, 0, 0, 1]);
    m.extend([0, 0, 0, 0, 0, 0, 0, 5]);
    m.extend([0xFF; 40]);
    m
}

fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("AACS/CPSUnit00002.cci", usage_file([2, 0x10])),
        ("AACS/CPSUnit00001.cci", usage_file([3, 0])),
        ("AACS/CPSUnit1.cci", usage_file([0, 0])),
        ("AACS/Content000.cer", cert()),
    ]
}

#[test]
fn the_facts_of_a_blu_ray() {
    let disc = disc(Some(aacs_state().mkb(mkb()).build()));
    let facts = disc.aacs_facts(&mut image(&files())).expect("AACS");
    let copy: Vec<_> = facts
        .copy_flags
        .iter()
        .map(|(unit, f)| (*unit, f.map(|f| (f.copy_control, f.image_constraint))))
        .collect();
    let want = [
        (1, Some((CopyControl::Never, true))),
        (2, Some((CopyControl::OneGeneration, false))),
    ];
    assert_eq!(copy, want, "by number; a name without five digits is none");
    assert_eq!(facts.content_cert_id, Some([1, 2, 3, 4, 5, 6]));
    assert_eq!(facts.bdj_root_hash, Some([0xB7; 20]));
    let list = |l: Option<RevocationList>| l.map(|l| (l.version, l.entries));
    assert_eq!(list(facts.revoked_hosts), Some((68, 1)));
    assert_eq!(list(facts.revoked_drives), Some((68, 0)));
}

/// A unit whose file is lost in both copies is unknown; the second copy saves the other.
#[test]
fn a_lost_usage_file_is_read_from_its_copy_or_unknown() {
    let disc = disc(Some(aacs_state().build()));
    let mut src = image(&[
        ("AACS/CPSUnit00001.cci", vec![]),
        ("AACS/CPSUnit00002.cci", vec![]),
        ("AACS/DUPLICATE/CPSUnit00002.cci", usage_file([3, 0])),
    ]);
    let facts = disc.aacs_facts(&mut src).expect("AACS");
    let known: Vec<_> = facts.copy_flags.iter().map(|f| f.1.is_some()).collect();
    assert_eq!(known, [false, true]);
    assert_eq!((facts.content_cert_id, facts.revoked_hosts), (None, None));
}

/// No layout of these files is published for AACS 2. Players rely on the ID of the certificate; the
/// rest is unknown, not guessed.
#[test]
fn a_uhd_has_the_facts_of_its_mkb_and_its_certificate_id() {
    let mut files = files();
    files[3].1[0] = 0x10;
    let disc = disc(Some(aacs_state().version(2).mkb(mkb()).build()));
    let facts = disc.aacs_facts(&mut image(&files)).expect("AACS");
    assert_eq!(facts.copy_flags, [(1, None), (2, None)]);
    assert_eq!(facts.content_cert_id, Some([1, 2, 3, 4, 5, 6]));
    assert_eq!(facts.bdj_root_hash, None);
    assert!(facts.revoked_hosts.is_some());
}

#[test]
fn a_disc_without_aacs_has_no_facts() {
    assert!(disc(None).aacs_facts(&mut image(&files())).is_none());
}

// ── The serial number ───────────────────────────────────────────────────────

/// A drive that answers everything with zeros, so no login works, and logs its commands.
struct ZeroDrive(std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>);
impl crate::scsi::ScsiTransport for ZeroDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        _: crate::scsi::DataDirection,
        data: &mut [u8],
        _: u32,
    ) -> Result<crate::scsi::ScsiResult> {
        self.0.lock().unwrap().push(cdb.to_vec());
        data.fill(0);
        Ok(crate::scsi::ScsiResult {
            status: 0,
            bytes_transferred: data.len(),
            sense: [0u8; 32],
        })
    }
}

/// The number read from a drive set up by `setup`, and the count of commands it was sent.
fn serial(disc: &Disc, setup: impl FnOnce(&mut Drive)) -> (Option<MediaSerial>, usize) {
    let log = std::sync::Arc::default();
    let mut drive = Drive::from_transport(Box::new(ZeroDrive(std::sync::Arc::clone(&log))));
    setup(&mut drive);
    log.lock().unwrap().clear();
    let c = freemkv_unlock::test_util::host_cert([0, 0, 0, 0, 0, 9], true);
    let opts = ScanOptions {
        credentials: Some(crate::DriveCredentials {
            host_certs: vec![crate::aacs::HostCert {
                private_key: c.private_key,
                certificate: c.certificate.clone(),
                private_key_v2: None,
                certificate_v2: None,
            }],
        }),
        ..Default::default()
    };
    let number = disc.read_media_serial(&mut drive, &opts);
    let sent = log.lock().unwrap().len();
    (number, sent)
}

/// Only a drive that the scan logged in to is asked, by a login of its own.
#[test]
fn only_a_drive_the_scan_logged_in_to_is_asked_for_the_serial_number() {
    let scanned = disc(Some(aacs_state().volume_id(VID).build()));
    let (number, sent) = serial(&scanned, |_| {});
    assert!(number.is_none() && sent > 0, "{sent} commands");

    assert_eq!(serial(&disc(None), |_| {}), (None, 0), "no AACS");
    let no_login = disc(Some(aacs_state().build()));
    assert_eq!(serial(&no_login, |_| {}), (None, 0), "no login");
    let firmware = serial(&scanned, |d| d.set_oem_vid_for_test(VID));
    assert_eq!(firmware, (None, 0), "the firmware gave the Volume ID");
    let firmware = serial(&scanned, |d| d.set_unlocker_name_for_test("freemkv"));
    assert_eq!(firmware, (None, 0), "unlocked by the firmware");
}
