//! Every function through its C form, on discs made here.

use super::*;
use crate::file::FileH;
use aacs::derive::derive_vuk;
use aacs::hddvd::{FILE_DATA, encrypt_file, encrypt_pack};
use aacs::login::test_util::{sign_content_cert, signature};
use aacs::mkb::AacsVersion;
use aacs::test_util::{
    audio_pack, container, cpi, cps_unit_usage, hl_pack, mkb, mkb_record, nav_pack, sealed_key,
    unit_key_ro, video_pack, vtkf,
};
use std::ffi::CString;
use std::path::Path;

#[path = "tests_drive.rs"]
mod with_a_drive;

const PROCESSING: [u8; 16] = [0x31; 16];
const MEDIA: [u8; 16] = [0x4D; 16];
const VOLUME_ID: [u8; 16] = [0x56; 16];
const UNITS: [[u8; 16]; 2] = [[0xA1; 16], [0xB2; 16]];

fn vuk() -> [u8; 16] {
    derive_vuk(&MEDIA, &VOLUME_ID)
}

// A disc in a folder, and the home of its user. They go when this is dropped.
struct Test(tempfile::TempDir);

impl Test {
    fn empty() -> Self {
        let dir = tempfile::tempdir().expect("folder");
        store::TEST_HOME.set(dir.path().join("home"));
        Test(dir)
    }

    // A Blu-ray whose titles 1 and 2 are in CPS units of their own, with limits on both.
    fn blu_ray() -> Self {
        let test = Self::empty();
        let sealed = UNITS.map(|key| sealed_key(&vuk(), &key));
        test.put(
            "disc/AACS/Unit_Key_RO.inf",
            &unit_key_ro(AacsVersion::V10, &sealed, &[1, 2]),
        );
        let mut block = mkb(68, &PROCESSING, &MEDIA);
        block.resize(100_000, 0);
        test.put("disc/AACS/MKB_RO.inf", &block);
        test.put(
            "disc/AACS/CPSUnit00001.cci",
            &cps_unit_usage([0x03, 0x18], 1, 0),
        );
        test.put(
            "disc/AACS/CPSUnit00002.cci",
            &cps_unit_usage([0x04, 0x12], 2, 0xFF),
        );
        test
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn put(&self, name: &str, data: &[u8]) {
        let path = self.path(name);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("folder");
        std::fs::write(path, data).expect("write");
    }

    fn remove(&self, name: &str) {
        std::fs::remove_file(self.path(name)).expect("remove");
    }

    // The key file of the user, with `keys` for the disc and `rest` for all.
    fn key_file(&self, title_keys: &str, keys: &str, rest: &str) {
        let hash = aacs::inf::disc_hash(&std::fs::read(self.path(title_keys)).expect("read"));
        let text = format!("{} = A disc {keys}\n{rest}\n", hex(&hash));
        self.put("home/config/aacs/KEYDB.cfg", text.as_bytes());
    }

    fn keys(&self, keys: &str) {
        self.key_file("disc/AACS/Unit_Key_RO.inf", keys, "");
    }

    fn open(&self) -> (Open, c_int) {
        self.open_at("disc", None)
    }

    fn open_at(&self, disc: &str, keys: Option<&str>) -> (Open, c_int) {
        let (disc, keys) = (
            c_path(&self.path(disc)),
            keys.map(|k| c_path(&self.path(k))),
        );
        let keys = keys.as_ref().map_or(null(), |keys| keys.as_ptr());
        let mut error = 77;
        let aacs = unsafe { aacs_open2(disc.as_ptr(), keys, &mut error) };
        assert!(!aacs.is_null());
        (Open(aacs), error)
    }

    fn opened(&self) -> Open {
        let (aacs, error) = self.open();
        assert_eq!(error, 0);
        aacs
    }
}

struct Open(*mut Aacs);

impl Drop for Open {
    fn drop(&mut self) {
        unsafe { aacs_close(self.0) };
    }
}

fn c_path(path: &Path) -> CString {
    CString::new(path.to_str().expect("path")).expect("path")
}

fn hex(bytes: &[u8]) -> String {
    let digits = bytes.iter().map(|b| format!("{b:02X}"));
    format!("0x{}", digits.collect::<String>())
}

fn bytes<'a>(at: *const u8, len: usize) -> Option<&'a [u8]> {
    (!at.is_null()).then(|| unsafe { std::slice::from_raw_parts(at, len) })
}

// A unit of a stream as the disc has it, and as it is meant to be read.
fn unit(key: &[u8; 16], seed: u8) -> (Vec<u8>, Vec<u8>) {
    let byte = |i: usize| match i % 192 {
        0 => 0xC0 | (seed & 0x3F),
        4 => 0x47,
        at => (at as u8).wrapping_mul(seed | 1),
    };
    let mut sealed: Vec<u8> = (0..ALIGNED_UNIT_LEN).map(byte).collect();
    let plain = content::cpi_cleared(sealed.clone());
    assert!(content::encrypt_unit(&mut sealed, key));
    (sealed, plain)
}

// Whether the unit opens, and holds what it should.
fn plays(aacs: &Open, key: &[u8; 16], seed: u8) -> bool {
    let (mut buf, plain) = unit(key, seed);
    match unsafe { aacs_decrypt_unit(aacs.0, buf.as_mut_ptr()) } {
        1 => {
            assert!(buf == plain);
            true
        }
        answer => {
            assert_eq!(answer, 0);
            false
        }
    }
}

#[test]
fn a_disc_opens_with_a_processing_key_and_its_volume_id() {
    let test = Test::blu_ray();
    let rest = format!("| PK | {}", hex(&PROCESSING));
    let inf = "disc/AACS/Unit_Key_RO.inf";
    test.key_file(inf, &format!("| I | {}", hex(&VOLUME_ID)), &rest);
    let aacs = test.opened();
    for (seed, key) in [(1, 0), (2, 1), (3, 1), (4, 0)] {
        // What fits once is kept: a unit with another key fails until the title is reset.
        unsafe { aacs_select_title(aacs.0, 0xFFFF) };
        assert!(plays(&aacs, &UNITS[key], seed));
        assert!(plays(&aacs, &UNITS[key], seed + 10));
        assert!(!plays(&aacs, &UNITS[1 - key], seed));
    }
    unsafe {
        assert_eq!(bytes(aacs_get_mk(aacs.0), 16), Some(&MEDIA[..]));
        assert_eq!(bytes(aacs_get_vid(aacs.0), 16), Some(&VOLUME_ID[..]));
        assert_eq!(aacs_get_mkb_version(aacs.0), 68);
        let id = aacs::inf::disc_hash(&std::fs::read(test.path(inf)).expect("read"));
        assert_eq!(bytes(aacs_get_disc_id(aacs.0), 20), Some(&id[..]));
        assert!(aacs_get_pmsn(aacs.0).is_null());
        assert_eq!(aacs_get_bus_encryption(aacs.0), 0);
    }
}

#[test]
fn a_selected_title_uses_the_key_of_its_unit() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    let aacs = test.opened();
    for (title, key) in [(1, 0), (2, 1), (0, 0), (2, 1)] {
        unsafe { aacs_select_title(aacs.0, title) };
        assert!(plays(&aacs, &UNITS[key], 5), "title {title}");
        assert!(!plays(&aacs, &UNITS[1 - key], 5), "title {title}");
    }
    // A title that the disc has not changes nothing.
    unsafe { aacs_select_title(aacs.0, 3) };
    assert!(plays(&aacs, &UNITS[1], 5));
}

// A program such as libbluray goes on with what it gets, whatever the answer is.
#[test]
fn a_damaged_unit_is_decrypted_as_far_as_it_is_whole() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    let aacs = test.opened();
    unsafe { aacs_select_title(aacs.0, 1) };
    let (mut buf, plain) = unit(&UNITS[0], 5);
    // The sync byte of packet 3 is in this block.
    buf[3 * 192] ^= 1;
    assert_eq!(unsafe { aacs_decrypt_unit(aacs.0, buf.as_mut_ptr()) }, 0);
    // Their flags still say encrypted, as for any unit that fails.
    content::mark_clear(&mut buf);
    assert!(buf[..3 * 192] == plain[..3 * 192] && buf[4 * 192..] == plain[4 * 192..]);
    assert!(buf != plain);
}

#[test]
fn a_search_leaves_a_title_that_was_selected_meanwhile() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    let aacs = test.opened();
    unsafe { aacs_select_title(aacs.0, 1) };
    let keys = UNITS.map(|key| Some(UnitCipher::new(&key)));
    let (mut sealed, plain) = unit(&UNITS[1], 5);
    assert!(unsafe { &*aacs.0 }.search(&keys, &mut sealed));
    assert!(sealed == plain);
    assert!(plays(&aacs, &UNITS[0], 5));
}

#[test]
fn a_handle_that_opens_again_starts_anew() {
    let test = Test::blu_ray();
    let (aacs, error) = test.open();
    assert_eq!(error, disc::NO_CONFIG);
    test.keys(&format!("| V | {}", hex(&vuk())));
    let disc = c_path(&test.path("disc"));
    let open = || unsafe { aacs_open_device(aacs.0, disc.as_ptr(), null()) };
    assert_eq!(open(), 0);
    unsafe { aacs_select_title(aacs.0, 2) };
    assert!(plays(&aacs, &UNITS[1], 5));
    assert_eq!(open(), 0);
    assert!(plays(&aacs, &UNITS[0], 5));
}

#[test]
fn a_disc_opens_with_any_of_the_keys_of_its_entry() {
    let test = Test::blu_ray();
    let [a, b] = UNITS.map(|key| hex(&key));
    for keys in [
        format!("| V | {}", hex(&vuk())),
        format!("| M | {} | I | {}", hex(&MEDIA), hex(&VOLUME_ID)),
        format!("| U | 1-{a} | 2-{b}"),
    ] {
        test.keys(&keys);
        let aacs = test.opened();
        assert!(plays(&aacs, &UNITS[1], 9), "{keys}");
    }
}

#[test]
fn a_disc_of_aacs_2_opens_with_a_key_of_its_own() {
    let test = Test::blu_ray();
    let mut cert = vec![0; 200];
    cert[0] = 0x10;
    test.put("disc/AACS/Content000.cer", &cert);
    let sealed = UNITS.map(|key| sealed_key(&vuk(), &key));
    let units = unit_key_ro(AacsVersion::V20, &sealed, &[1, 2]);
    test.put("disc/AACS/Unit_Key_RO.inf", &units);
    test.keys(&format!("| V | {}", hex(&vuk())));
    let disc = c_path(&test.path("disc"));
    let aacs = Open(unsafe { aacs_open(disc.as_ptr(), null()) });
    assert!(!aacs.0.is_null());
    for (title, key) in [(1, 0), (2, 1)] {
        unsafe { aacs_select_title(aacs.0, title) };
        assert!(plays(&aacs, &UNITS[key], 7), "title {title}");
    }
}

#[test]
fn the_key_file_that_the_program_names_is_the_one() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    std::fs::rename(test.path("home/config/aacs/KEYDB.cfg"), test.path("my.cfg")).expect("move");
    assert_eq!(test.open().1, disc::NO_CONFIG);
    let (aacs, error) = test.open_at("disc", Some("my.cfg"));
    assert_eq!(error, 0);
    assert!(plays(&aacs, &UNITS[0], 1));
    // The one for all users of the machine is read after the user's own.
    test.put("home/config/aacs/KEYDB.cfg", b"; empty");
    std::fs::create_dir_all(test.path("home/system/aacs")).expect("folder");
    std::fs::rename(test.path("my.cfg"), test.path("home/system/aacs/KEYDB.cfg")).expect("move");
    assert_eq!(test.open().1, 0);
}

#[test]
fn a_disc_that_cannot_be_opened_says_why() {
    let test = Test::blu_ray();
    let (aacs, error) = test.open();
    assert_eq!(error, disc::NO_CONFIG);
    // The handle is there for what the disc says without a key.
    unsafe {
        assert_eq!(aacs_get_mkb_version(aacs.0), 68);
        assert!(!aacs_get_disc_id(aacs.0).is_null());
        assert!(aacs_get_mk(aacs.0).is_null() && aacs_get_vid(aacs.0).is_null());
        let (mut buf, mut clear) = unit(&UNITS[0], 1);
        assert_eq!(aacs_decrypt_unit(aacs.0, buf.as_mut_ptr()), -1);
        assert_eq!(aacs_decrypt_unit(aacs.0, clear.as_mut_ptr()), 1);
        assert!(aacs_open(c_path(&test.path("disc")).as_ptr(), null()).is_null());
    }
    test.keys("");
    assert_eq!(test.open().1, disc::NO_PK);
    let pk = format!("| PK | {}", hex(&PROCESSING));
    test.key_file("disc/AACS/Unit_Key_RO.inf", "", &pk);
    assert_eq!(test.open().1, disc::MMC_OPEN);
    let mut cert = vec![0; 200];
    cert[0] = 0x10;
    test.put("disc/AACS/Content000.cer", &cert);
    let sealed = [sealed_key(&vuk(), &UNITS[0])];
    test.put(
        "disc/AACS/Unit_Key_RO.inf",
        &unit_key_ro(AacsVersion::V20, &sealed, &[1]),
    );
    test.keys("");
    // The cache has the media key from before.
    let _ = std::fs::remove_dir_all(test.path("home/cache"));
    assert_eq!(test.open().1, disc::UNSUPPORTED_DISC);
    test.remove("disc/AACS/Unit_Key_RO.inf");
    assert_eq!(test.open().1, disc::CORRUPTED_DISC);
    assert_eq!(test.open_at("nowhere", None).1, disc::CORRUPTED_DISC);
}

#[test]
fn a_disc_without_limits_and_keys_opens_when_its_usage_files_say_so() {
    let test = Test::blu_ray();
    test.put(
        "disc/AACS/CPSUnit00001.cci",
        &cps_unit_usage([0x04, 0x10], 1, 0),
    );
    assert_eq!(test.open().1, disc::NO_CONFIG, "the second unit has limits");
    test.put(
        "disc/AACS/CPSUnit00002.cci",
        &cps_unit_usage([0x04, 0x10], 1, 0),
    );
    let aacs = test.opened();
    let mut clear = unit(&UNITS[0], 1).1;
    assert_eq!(unsafe { aacs_decrypt_unit(aacs.0, clear.as_mut_ptr()) }, 1);
}

// Whatever their order is in the key file.
#[test]
fn a_unit_key_of_the_key_file_is_for_the_unit_of_its_number() {
    let test = Test::blu_ray();
    let [a, b] = UNITS.map(|key| hex(&key));
    test.keys(&format!("| U | 2-{b} | 1-{a}"));
    let aacs = test.opened();
    for (key, title) in UNITS.iter().zip(1..) {
        unsafe { aacs_select_title(aacs.0, title) };
        assert!(plays(&aacs, key, 1), "{title}");
    }
    test.keys(&format!("| U | 2-{b}"));
    let aacs = test.opened();
    for (key, title) in UNITS.iter().zip(1..) {
        unsafe { aacs_select_title(aacs.0, title) };
        assert_eq!(plays(&aacs, key, 1), title == 2, "{title}");
    }
}

#[test]
fn a_damaged_file_is_read_from_its_copy() {
    let test = Test::blu_ray();
    test.keys(&format!("| I | {} | M | {}", hex(&VOLUME_ID), hex(&MEDIA)));
    for name in ["Unit_Key_RO.inf", "MKB_RO.inf", "CPSUnit00001.cci"] {
        let data = std::fs::read(test.path(&format!("disc/AACS/{name}"))).expect("read");
        test.put(&format!("disc/AACS/DUPLICATE/{name}"), &data);
        test.put(&format!("disc/AACS/{name}"), &[0xFF; 40]);
    }
    let aacs = test.opened();
    assert!(plays(&aacs, &UNITS[1], 1));
    assert_eq!(unsafe { aacs_get_mkb_version(aacs.0) }, 68);
    let cci = unsafe { aacs_get_basic_cci(aacs.0, 1) };
    assert!(!cci.is_null());
    unsafe { libc::free(cci.cast()) };
}

// A cut MKB may lack the records that lead to the keys. It is used when there is no better one.
#[test]
fn a_cut_mkb_gives_way_to_its_copy() {
    let whole = mkb(68, &PROCESSING, &MEDIA);
    // An image holds a lost part as zeros, like the end.
    let lost = [&whole[..32], &[0; 65_504][..], &[7; 4096][..]].concat();
    for damaged in [&whole[..36], &lost] {
        let test = Test::blu_ray();
        let rest = format!("| PK | {}", hex(&PROCESSING));
        let inf = "disc/AACS/Unit_Key_RO.inf";
        test.key_file(inf, &format!("| I | {}", hex(&VOLUME_ID)), &rest);
        test.put("disc/AACS/MKB_RO.inf", damaged);
        let (aacs, error) = test.open();
        assert_eq!(error, disc::NO_PK);
        assert_eq!(unsafe { aacs_get_mkb_version(aacs.0) }, 68);
        test.put("disc/AACS/DUPLICATE/MKB_RO.inf", &whole);
        assert!(plays(&test.opened(), &UNITS[0], 1));
    }
}

// The keys of 60 units fill more than a sector. One lost in an image takes only some of them.
#[test]
fn a_key_in_a_lost_sector_comes_from_the_copy() {
    let test = Test::blu_ray();
    let name = "disc/AACS/Unit_Key_RO.inf";
    let mut sealed = vec![sealed_key(&vuk(), &UNITS[0]); 59];
    sealed.push(sealed_key(&vuk(), &UNITS[1]));
    let whole = unit_key_ro(AacsVersion::V10, &sealed, &[1, 60]);
    let mut lost = whole.clone();
    lost[2048..].fill(0);
    let keys = format!("| I | {} | M | {}", hex(&VOLUME_ID), hex(&MEDIA));
    // Without a copy, the keys that are left still serve.
    test.put(name, &lost);
    test.keys(&keys);
    let aacs = test.opened();
    assert!(plays(&aacs, &UNITS[0], 1));
    unsafe { aacs_select_title(aacs.0, 0xFFFF) };
    assert!(!plays(&aacs, &UNITS[1], 1));
    test.put(name, &whole);
    test.keys(&keys);
    test.put("disc/AACS/DUPLICATE/Unit_Key_RO.inf", &whole);
    test.put(name, &lost);
    let aacs = test.opened();
    assert!(plays(&aacs, &UNITS[1], 1));
}

// An image names the size of its files: one with records without end must not take all memory.
#[test]
fn an_mkb_is_read_up_to_a_limit() {
    use std::io::{Seek, SeekFrom, Write};
    let test = Test::blu_ray();
    let path = test.path("disc/AACS/MKB_RO.inf");
    let mut file = std::fs::File::create(path).expect("create");
    // Five records of 16 MiB, then a good MKB.
    for _ in 0..5 {
        file.write_all(&[1, 0xFF, 0xFF, 0xFF]).expect("write");
        file.seek(SeekFrom::Current(0xFF_FFFB)).expect("seek");
    }
    file.write_all(&mkb(68, &PROCESSING, &MEDIA))
        .expect("write");
    let (aacs, _) = test.open();
    assert_eq!(unsafe { aacs_get_mkb_version(aacs.0) }, 0);
}

#[test]
fn the_copy_control_flags_of_a_title() {
    let test = Test::blu_ray();
    let (aacs, _) = test.open();
    let cci = |title| {
        let cci = unsafe { aacs_get_basic_cci(aacs.0, title) };
        let copy = unsafe { cci.as_ref() }.copied();
        unsafe { libc::free(cci.cast()) };
        copy.map(|c| {
            let flags = [c.epn, c.cci, c.image_constraint, c.digital_only, c.apstb];
            (
                flags,
                c.num_titles,
                c.title_type[0],
                c.title_type[1..] == [0; 127],
            )
        })
    };
    assert_eq!(cci(1), Some(([0, 3, 1, 1, 0], 1, 0, true)));
    // Of the eight bits that are set two are of a title.
    assert_eq!(cci(2), Some(([1, 0, 1, 0, 2], 2, 0xC0, true)));
    assert_eq!(cci(0xFFFF), cci(1));
    assert_eq!(cci(3), None);
    assert_eq!(size_of::<BasicCci>(), 136);
}

// The files are numbered from 1, and `digital_only` is the bit 0x08 alone.
#[test]
fn the_copy_control_flags_are_those_of_the_title_s_own_unit() {
    let test = Test::empty();
    let digital_only = |titles: &[u16], title| {
        let sealed: Vec<_> = titles
            .iter()
            .map(|_| sealed_key(&vuk(), &UNITS[0]))
            .collect();
        test.put(
            "disc/AACS/Unit_Key_RO.inf",
            &unit_key_ro(AacsVersion::V10, &sealed, titles),
        );
        let (aacs, _) = test.open();
        let cci = unsafe { aacs_get_basic_cci(aacs.0, title) };
        let flag = unsafe { cci.as_ref() }.map(|cci| cci.digital_only);
        unsafe { libc::free(cci.cast()) };
        flag
    };
    for (file, flags) in [("CPSUnit00001.cci", 0x08), ("CPSUnit00002.cci", 0x40)] {
        let usage = cps_unit_usage([0, flags], 1, 0);
        test.put(&format!("disc/AACS/{file}"), &usage);
    }
    assert_eq!(digital_only(&[1], 1), Some(1), "the only unit");
    assert_eq!(digital_only(&[1, 2], 1), Some(1));
    assert_eq!(digital_only(&[1, 2], 2), Some(0), "the second of two");
}

#[test]
fn the_facts_of_the_content_certificate() {
    let test = Test::blu_ray();
    let mut cert = vec![0u8; 26 + 62];
    cert[1] = 0x80;
    cert[14..20].copy_from_slice(b"CERTID");
    cert[25] = 62;
    cert[67] = 1;
    cert[46..66].fill(0x99);
    sign_content_cert(&mut cert);
    test.put("disc/AACS/Content001.cer", &cert);
    let (aacs, _) = test.open();
    unsafe {
        assert_eq!(
            bytes(aacs_get_content_cert_id(aacs.0), 6),
            Some(&b"CERTID"[..])
        );
        assert_eq!(
            bytes(aacs_get_bdj_root_cert_hash(aacs.0), 20),
            Some(&[0x99; 20][..])
        );
        assert!(aacs2_get_bdj_root_cert_hash(aacs.0).is_null());
        assert_eq!(aacs_get_bus_encryption(aacs.0), 1);
    }
    let mut cert = vec![0u8; 26 + 102];
    (cert[0], cert[25]) = (0x10, 102);
    cert[14..20].copy_from_slice(b"CERT_2");
    cert[60..92].fill(0x77);
    sign_content_cert(&mut cert);
    test.put("disc/AACS/Content000.cer", &cert);
    let (aacs, _) = test.open();
    unsafe {
        assert_eq!(
            bytes(aacs_get_content_cert_id(aacs.0), 6),
            Some(&b"CERT_2"[..])
        );
        assert!(aacs_get_bdj_root_cert_hash(aacs.0).is_null());
        assert_eq!(
            bytes(aacs2_get_bdj_root_cert_hash(aacs.0), 32),
            Some(&[0x77; 32][..])
        );
    }
    // Changed since the authority signed it: it says nothing any more.
    cert[14] ^= 1;
    test.put("disc/AACS/Content000.cer", &cert);
    let (aacs, _) = test.open();
    unsafe {
        assert!(aacs_get_content_cert_id(aacs.0).is_null());
        assert!(aacs2_get_bdj_root_cert_hash(aacs.0).is_null());
    }
}

// ── HD DVD ──────────────────────────────────────────────────────────────────

const TITLES: [(u32, [u8; 16]); 2] = [(1, [0xD1; 16]), (5, [0xD5; 16])];

fn hd_dvd() -> Test {
    let test = Test::empty();
    test.put(
        "disc/AACS/VTKF000.AACS",
        &vtkf("VPLST000.XPL", &vuk(), &TITLES),
    );
    let other = [(1, [0xE1; 16])];
    test.put(
        "disc/AACS_BAK/VTKF004.AACS",
        &vtkf("VPLST004.XPL", &vuk(), &other),
    );
    test.put("disc/AACS/MKBROM.AACS", &mkb(9, &PROCESSING, &MEDIA));
    test
}

fn decrypt(aacs: &Open, pack: &mut [u8]) -> c_int {
    assert_eq!(pack.len(), PACK_LEN);
    unsafe { aacs_decrypt_unit(aacs.0, pack.as_mut_ptr()) }
}

#[test]
fn the_packs_of_an_hd_dvd_open_in_the_order_of_the_stream() {
    let test = hd_dvd();
    let keys = format!("| I | {}", hex(&VOLUME_ID));
    let rest = format!("| PK | {}", hex(&PROCESSING));
    test.key_file("disc/AACS/VTKF000.AACS", &keys, &rest);
    let aacs = test.opened();
    assert_eq!(unsafe { aacs_get_mkb_version(aacs.0) }, 9);
    for (playlist, number, key) in [(0, 1, 0xD1), (0, 5, 0xD5), (4, 1, 0xE1)] {
        unsafe { aacs_select_title(aacs.0, playlist) };
        let cpi = cpi(number, 1);
        let plain = audio_pack(7);
        let mut pack = plain.clone();
        encrypt_pack(&mut pack, &[key; 16], &cpi);
        let sealed = pack.clone();
        assert_eq!(decrypt(&aacs, &mut pack), 0, "before a navigation pack");
        assert!(pack == sealed);
        let nav = nav_pack(&cpi);
        let mut same = nav.clone();
        assert_eq!(decrypt(&aacs, &mut same), 1);
        assert!(same == nav);
        assert_eq!(decrypt(&aacs, &mut pack), 1);
        assert!(pack == plain);
        // A highlight pack carries no flag and is encrypted all the same.
        let mut pack = hl_pack();
        encrypt_pack(&mut pack, &[key; 16], &cpi);
        assert_eq!(decrypt(&aacs, &mut pack), 1);
        assert!(pack == hl_pack());
        let mut clear = video_pack(3);
        assert_eq!(decrypt(&aacs, &mut clear), 1);
        assert!(clear == video_pack(3));
    }
    assert_eq!(decrypt(&aacs, &mut [0; PACK_LEN]), 0, "no pack");
    // A playlist that the disc has not leaves no key.
    unsafe { aacs_select_title(aacs.0, 1000) };
    let mut pack = audio_pack(7);
    encrypt_pack(&mut pack, &[0xD1; 16], &cpi(1, 1));
    assert_eq!(decrypt(&aacs, &mut nav_pack(&cpi(1, 1))), 1);
    assert_eq!(decrypt(&aacs, &mut pack), 0);
}

#[test]
fn a_menu_file_of_an_hd_dvd_opens_with_a_key_of_its_playlist() {
    let test = hd_dvd();
    let entry = format!("| T | 1-{} | 5-{}", hex(&TITLES[0].1), hex(&TITLES[1].1));
    for keys in [format!("| V | {}", hex(&vuk())), entry] {
        test.key_file("disc/AACS/VTKF000.AACS", &keys, "");
        let aacs = test.opened();
        let plain = container(0x01, 5, b"<root>a menu of an HD DVD</root>");
        let mut file = plain.clone();
        encrypt_file(&mut file, &TITLES[1].1);
        let sealed = file.clone();
        let open = |file: &mut [u8]| {
            let size = file.len();
            unsafe { aacs_decrypt_file(aacs.0, file.as_mut_ptr(), size) }
        };
        assert_eq!(open(&mut file), 0, "no playlist selected");
        unsafe { aacs_select_title(aacs.0, 0) };
        assert_eq!(open(&mut file), 1);
        assert!(file == plain && file[FILE_DATA..].starts_with(b"<root>"));
        assert_eq!(open(&mut sealed.clone()[..300]), 0, "cut short");
        let mut other = container(0x01, 2, b"no key for it");
        assert_eq!(open(&mut other), 0);
        let mut clear = container(0x00, 5, b"not encrypted");
        assert_eq!(open(&mut clear), 0);
    }
}

#[test]
fn an_hd_dvd_without_a_key_does_not_open() {
    let test = hd_dvd();
    assert_eq!(test.open().1, disc::NO_CONFIG);
    test.key_file("disc/AACS/VTKF000.AACS", "", "");
    assert_eq!(test.open().1, disc::NO_PK);
}

// ── Where the files come from ───────────────────────────────────────────────

// The disc in `folder`, opened by the program from the root of the disc.
struct Program {
    folder: PathBuf,
    asked: Vec<String>,
}

unsafe extern "C" fn open_from(program: *mut c_void, name: *const c_char) -> *mut FileH {
    let program = unsafe { &mut *program.cast::<Program>() };
    let name = unsafe { CStr::from_ptr(name) }.to_str().expect("name");
    program.asked.push(name.replace('\\', "/"));
    let path = c_path(&program.folder.join(name));
    unsafe { file::open_native(path.as_ptr(), c"rb".as_ptr()) }
}

#[test]
fn the_program_can_read_the_files_of_the_disc() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    let mut program = Program {
        folder: test.path("disc"),
        asked: Vec::new(),
    };
    let aacs = Open(aacs_init());
    let error = unsafe {
        aacs_set_fopen(aacs.0, (&raw mut program).cast(), Some(open_from));
        aacs_open_device(aacs.0, null(), null())
    };
    assert_eq!(error, 0);
    assert!(plays(&aacs, &UNITS[1], 1));
    drop(aacs);
    assert!(program.asked.contains(&"AACS/Unit_Key_RO.inf".to_string()));
    // Without the path and the function there is nothing to read.
    let aacs = Open(aacs_init());
    let error = unsafe { aacs_open_device(aacs.0, null(), null()) };
    assert_eq!(error, disc::CORRUPTED_DISC);
}

#[test]
fn a_disc_image_opens_by_its_path() {
    use udf::SectorRead;
    use udf::fixture::{PART_START, dir, file_with, volume};
    let test = Test::blu_ray();
    test.keys(&format!("| I | {} | M | {}", hex(&VOLUME_ID), hex(&MEDIA)));
    let read = |name| std::fs::read(test.path(&format!("disc/AACS/{name}"))).expect("read");
    let files = vec![
        file_with("Unit_Key_RO.inf", 20, 100, read("Unit_Key_RO.inf"), false),
        file_with("MKB_RO.inf", 21, 200, read("MKB_RO.inf"), false),
    ];
    let root = dir("", 10, vec![], vec![dir("AACS", 14, files, vec![])]);
    let mut image = vec![0; (PART_START as usize + 300) * udf::SECTOR_BYTES];
    volume(&root)
        .read_sectors(0, &mut image, true)
        .expect("image");
    test.put("disc.iso", &image);
    let (aacs, error) = test.open_at("disc.iso", None);
    assert_eq!(error, 0);
    assert!(plays(&aacs, &UNITS[0], 1));
    assert_eq!(unsafe { aacs_get_mkb_version(aacs.0) }, 68);
}

// The function is for the whole process, and other tests run meanwhile: it opens what it is asked.
static OPENED: Mutex<Vec<String>> = Mutex::new(Vec::new());

unsafe extern "C" fn open_noting(path: *const c_char, mode: *const c_char) -> *mut FileH {
    let name = unsafe { CStr::from_ptr(path) }.to_string_lossy();
    lock(&OPENED).push(name.into_owned());
    unsafe { file::open_native(path, mode) }
}

#[test]
fn the_program_can_open_all_files_itself() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    let first = aacs_register_file(Some(open_noting));
    assert!(first.is_some());
    let aacs = test.opened();
    assert!(plays(&aacs, &UNITS[0], 1));
    let second = aacs_register_file(first);
    assert_eq!(
        second.map(|f| f as *const () as usize),
        Some(open_noting as *const () as usize)
    );
    let opened = lock(&OPENED);
    let here = test.0.path().to_str().expect("path");
    let ours = |name: &str| {
        opened
            .iter()
            .any(|p| p.starts_with(here) && p.ends_with(name))
    };
    assert!(ours("KEYDB.cfg") && ours("Unit_Key_RO.inf"), "{opened:?}");
}

#[test]
fn a_file_of_the_system_works_as_the_header_says() {
    let test = Test::empty();
    let path = c_path(&test.path("file"));
    let open = file::open_native;
    unsafe {
        let file = open(path.as_ptr(), c"wb".as_ptr());
        let f = &*file;
        assert_eq!(
            f.write.expect("write")(file, b"0123456789".as_ptr(), 10),
            10
        );
        assert_eq!(f.write.expect("write")(file, null(), 1), -1);
        f.close.expect("close")(file);

        let file = open(path.as_ptr(), c"rb".as_ptr());
        let f = &*file;
        let (seek, tell, eof) = (
            f.seek.expect("seek"),
            f.tell.expect("tell"),
            f.eof.expect("eof"),
        );
        let mut buf = [0u8; 8];
        let mut read = |n| f.read.expect("read")(file, buf.as_mut_ptr(), n);
        assert_eq!((read(8), eof(file), tell(file)), (8, 0, 8));
        assert_eq!((read(8), eof(file), read(8)), (2, 1, 0));
        assert_eq!((seek(file, -4, 2), eof(file), read(2)), (6, 0, 2));
        assert_eq!((seek(file, -3, 1), tell(file)), (5, 5));
        assert_eq!(
            (seek(file, -1, 0), seek(file, 0, 3), read(-1)),
            (-1, -1, -1)
        );
        f.close.expect("close")(file);
        assert!(open(c_path(&test.path("none")).as_ptr(), c"rb".as_ptr()).is_null());
        assert!(open(null(), null()).is_null());
    }
}

// ── What is kept ────────────────────────────────────────────────────────────

#[test]
fn keys_that_were_worked_out_are_kept_and_used() {
    let test = Test::blu_ray();
    let inf = "disc/AACS/Unit_Key_RO.inf";
    let pk = format!("| PK | {}", hex(&PROCESSING));
    test.key_file(inf, &format!("| I | {}", hex(&VOLUME_ID)), &pk);
    let id = aacs::inf::disc_hash(&std::fs::read(test.path(inf)).expect("read"));
    let id = hex(&id)[2..].to_lowercase();
    let kept = |kind| test.path(&format!("home/cache/aacs/{kind}/{id}"));

    // Nothing is kept when the program does not want it.
    let aacs = Open(aacs_init());
    unsafe {
        aacs_set_key_caching(aacs.0, 0);
        let disc = c_path(&test.path("disc"));
        assert_eq!(aacs_open_device(aacs.0, disc.as_ptr(), null()), 0);
    }
    assert!(!test.path("home/cache").exists());

    drop(test.opened());
    let text = std::fs::read_to_string(kept("mk")).expect("kept");
    assert_eq!(text, hex(&MEDIA)[2..].to_lowercase());
    // The volume ID was taken from the key file: what follows from it is not kept.
    assert!(!kept("vid").exists() && !kept("vuk").exists());

    // With both there, as after a drive was read, the disc opens without a key file.
    test.put(
        &format!("home/cache/aacs/vid/{id}"),
        &hex(&VOLUME_ID).as_bytes()[2..],
    );
    test.remove("home/config/aacs/KEYDB.cfg");
    assert!(plays(&test.opened(), &UNITS[0], 1));
    assert!(kept("vuk").exists());
    std::fs::remove_dir_all(test.path("home/cache/aacs/mk")).expect("remove");
    test.remove("disc/AACS/MKB_RO.inf");
    assert!(plays(&test.opened(), &UNITS[0], 1));
}

// Puts a revocation list of the kind `kind` behind the records of `mkb`.
fn revoke(mkb: &mut Vec<u8>, kind: u8, entries: &[(u16, [u8; 6])]) {
    let count = (entries.len() as u32).to_be_bytes();
    let mut body = [count, count].concat();
    for (range, id) in entries {
        body.extend(range.to_be_bytes());
        body.extend(id);
    }
    // The signature is on the length of the record too.
    let head = mkb_record(kind, &vec![0; body.len() + 40])[..4].to_vec();
    // The version record is the first, with 12 bytes.
    let signed = [&mkb[..12], &head, &body].concat();
    mkb.extend([&head[..], &body, &signature(&signed)].concat());
}

#[test]
fn the_newest_revocation_lists_are_kept() {
    let list = |get: unsafe extern "C" fn(*mut c_int, *mut c_int) -> *mut RlEntry| {
        let (mut count, mut version) = (77, 77);
        let mut list = unsafe { get(&mut count, &mut version) };
        let ids: Vec<_> = match list.is_null() {
            true => Vec::new(),
            false => unsafe { std::slice::from_raw_parts(list, count as usize) }
                .iter()
                .map(|e| (e.range, e.id))
                .collect(),
        };
        unsafe { aacs_free_rl(&mut list) };
        assert!(list.is_null());
        assert_eq!(count as usize, ids.len());
        (version, ids)
    };
    let test = Test::blu_ray();
    assert_eq!(list(aacs_get_hrl), (0, vec![]));
    test.keys("");
    let (old, new) = ([(0, [1; 6])], [(0, [1; 6]), (3, [2; 6])]);
    for (version, entries, kept) in [(10, &old[..], 10), (12, &new[..], 12), (11, &old[..], 12)] {
        let mut block = mkb(version, &PROCESSING, &MEDIA);
        revoke(&mut block, 0x21, entries);
        let drives = if version == 12 { &old[..] } else { &[] };
        revoke(&mut block, 0x20, drives);
        test.put("disc/AACS/MKB_RO.inf", &block);
        test.open();
        let want = if kept == 12 { &new[..] } else { &old[..] };
        assert_eq!(list(aacs_get_hrl), (kept, want.to_vec()));
        // An empty list is not kept.
        let want = if kept == 12 {
            (12, old.to_vec())
        } else {
            (0, vec![])
        };
        assert_eq!(list(aacs_get_drl), want);
    }
    assert_eq!(size_of::<RlEntry>(), 8);
    unsafe {
        assert!(!aacs_get_hrl(null_mut(), null_mut()).is_null());
        aacs_free_rl(null_mut());
    }
}

#[test]
fn a_device_has_one_binding_id_and_many_nonces() {
    let test = Test::empty();
    let numbers = || {
        let aacs = Open(aacs_init());
        let get = |at| <[u8; 16]>::try_from(bytes(at, 16).expect("number")).expect("16 bytes");
        unsafe {
            let id = get(aacs_get_device_binding_id(aacs.0));
            [
                id,
                get(aacs_get_device_nonce(aacs.0)),
                get(aacs_get_device_nonce(aacs.0)),
            ]
        }
    };
    let (a, b) = (numbers(), numbers());
    assert_eq!(a[0], b[0]);
    let mut all = [a[0], a[1], a[2], b[1], b[2], [0; 16]];
    all.sort();
    assert!(all.windows(2).all(|two| two[0] != two[1]));
    let file = std::fs::read(test.path("home/config/aacs/device_binding_id")).expect("kept");
    assert_eq!(file, [&16u32.to_ne_bytes()[..], &a[0]].concat());
}

// ── The rest ────────────────────────────────────────────────────────────────

#[test]
fn threads_can_decrypt_at_the_same_time() {
    let test = Test::blu_ray();
    test.keys(&format!("| V | {}", hex(&vuk())));
    let aacs = test.opened();
    let handle = aacs.0 as usize;
    std::thread::scope(|threads| {
        for seed in 0..4 {
            threads.spawn(move || {
                for _ in 0..50 {
                    let (mut buf, plain) = unit(&UNITS[1], seed);
                    let aacs = handle as *mut Aacs;
                    assert_eq!(unsafe { aacs_decrypt_unit(aacs, buf.as_mut_ptr()) }, 1);
                    assert!(buf == plain);
                }
            });
        }
    });
}

#[test]
fn a_bus_encryption_is_not_there_without_a_drive() {
    let test = Test::blu_ray();
    let (aacs, _) = test.open();
    let (mut buf, _) = unit(&UNITS[0], 1);
    let same = buf.clone();
    assert_eq!(unsafe { aacs_decrypt_bus(aacs.0, buf.as_mut_ptr()) }, 1);
    assert!(buf == same);
}

#[test]
fn errors_have_a_text_and_the_library_a_version() {
    let text = |error| unsafe { CStr::from_ptr(aacs_error_str(error)) };
    assert_eq!(text(0), c"Success");
    assert_eq!(text(disc::NO_PK), c"No matching processing key");
    assert_eq!(text(disc::UNSUPPORTED_DISC), c"Unsupported AACS version");
    for unknown in [1, -11, c_int::MIN, c_int::MAX] {
        assert_eq!(text(unknown), c"Unknown error code");
    }
    let (mut major, mut minor, mut micro) = (0, 0, 0);
    unsafe { aacs_get_version(&mut major, &mut minor, &mut micro) };
    assert_eq!([major, minor, micro], VERSION);
    unsafe { aacs_get_version(null_mut(), null_mut(), null_mut()) };
    let header = include_str!("../include/libaacs/aacs-version.h");
    assert!(header.contains(&format!("\"{major}.{minor}.{micro}\"")));
}

#[test]
fn null_gets_the_error_value() {
    let none: *mut Aacs = null_mut();
    unsafe {
        assert_eq!(aacs_open_device(none, null(), null()), UNKNOWN);
        assert!(aacs_open(null(), null()).is_null());
        aacs_close(none);
        aacs_set_key_caching(none, 1);
        aacs_set_fopen(none, null_mut(), None);
        aacs_select_title(none, 1);
        let mut buf = [0u8; ALIGNED_UNIT_LEN];
        assert_eq!(aacs_decrypt_unit(none, buf.as_mut_ptr()), 0);
        assert_eq!(aacs_decrypt_bus(none, buf.as_mut_ptr()), 0);
        assert_eq!(aacs_decrypt_file(none, buf.as_mut_ptr(), buf.len()), 0);
        assert_eq!(aacs_get_mkb_version(none), 0);
        assert_eq!(aacs_get_bus_encryption(none), 0);
        assert!(aacs_get_basic_cci(none, 1).is_null());
        for get in [
            aacs_get_disc_id,
            aacs_get_vid,
            aacs_get_pmsn,
            aacs_get_mk,
            aacs_get_content_cert_id,
            aacs_get_bdj_root_cert_hash,
            aacs2_get_bdj_root_cert_hash,
            aacs_get_device_binding_id,
            aacs_get_device_nonce,
        ] {
            let get: unsafe extern "C" fn(*mut Aacs) -> *const u8 = get;
            assert!(get(none).is_null());
        }
    }
    let test = Test::blu_ray();
    let (aacs, _) = test.open();
    unsafe {
        assert_eq!(aacs_decrypt_unit(aacs.0, null_mut()), 0);
        assert_eq!(aacs_decrypt_bus(aacs.0, null_mut()), 0);
        assert_eq!(aacs_decrypt_file(aacs.0, null_mut(), 500), 0);
        assert!(aacs_get_basic_cci(aacs.0, 9).is_null());
    }
}
