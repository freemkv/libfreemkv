//! The decrypted-name rename, planned by `udf` and written by this crate.

use crate::consts::SECTOR_BYTES;
use crate::dirimage::DirImage;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::udf::{NameRule, SectorBytePatch, UdfFs};
use ::udf::image::NamePlan;
use ::udf::parse_udf_name;

/// `UdfFs` over any reader of this crate, with its errors.
pub(crate) trait OverSectorSource {
    fn rename_plan(&self, reader: &mut dyn SectorSource, rules: &[NameRule]) -> Result<NamePlan>;
    /// The patches of a plan that fills nothing.
    fn name_patches(
        &self,
        reader: &mut dyn SectorSource,
        rules: &[NameRule],
    ) -> Result<Vec<SectorBytePatch>>;
    fn contents(&self, reader: &mut dyn SectorSource, path: &str) -> Result<Vec<u8>>;
}

impl OverSectorSource for UdfFs {
    fn rename_plan(&self, reader: &mut dyn SectorSource, rules: &[NameRule]) -> Result<NamePlan> {
        Ok(self.name_plan(reader, rules)?)
    }

    fn name_patches(
        &self,
        reader: &mut dyn SectorSource,
        rules: &[NameRule],
    ) -> Result<Vec<SectorBytePatch>> {
        let plan = self.rename_plan(reader, rules)?;
        assert!(plan.fills.is_empty(), "the plan also rebuilds sectors");
        Ok(plan.patches)
    }

    fn contents(&self, reader: &mut dyn SectorSource, path: &str) -> Result<Vec<u8>> {
        Ok(self.read_file(reader, path)?)
    }
}

pub(crate) fn read_sector(reader: &mut dyn SectorSource, lba: u32, bytes: &mut [u8]) -> Result<()> {
    assert_eq!(reader.read_sectors(lba, 1, bytes, true)?, SECTOR_BYTES);
    Ok(())
}

const RULE: &[NameRule] = &[NameRule {
    dir: "/AACS",
    from: "Unit_Key_RO.inf",
    to: "Unit_Key_RO.bak",
}];

// Polynomial long division, independent of the production CRC implementation.
fn crc_oracle(bytes: &[u8]) -> u16 {
    let mut remainder = 0u32;
    for &byte in bytes {
        remainder = (remainder << 8) ^ (u32::from(byte) << 16);
        for shift in (0..8).rev() {
            if remainder & (1 << (16 + shift)) != 0 {
                remainder ^= 0x1_1021 << shift;
            }
        }
    }
    remainder as u16
}

fn fid(name: &str, icb: u32, flags: u8, block: u32) -> Vec<u8> {
    let mut bytes = vec![0; (38 + 1 + name.len() + 3) & !3];
    bytes[..2].copy_from_slice(&257u16.to_le_bytes());
    bytes[2..4].copy_from_slice(&3u16.to_le_bytes());
    bytes[12..16].copy_from_slice(&block.to_le_bytes());
    bytes[18] = flags;
    bytes[19] = (name.len() + 1) as u8;
    bytes[20..24].copy_from_slice(&(SECTOR_BYTES as u32).to_le_bytes());
    bytes[24..28].copy_from_slice(&icb.to_le_bytes());
    bytes[28..30].copy_from_slice(&1u16.to_le_bytes());
    bytes[38] = 8;
    bytes[39..39 + name.len()].copy_from_slice(name.as_bytes());
    let crc_len = bytes.len() - 16;
    bytes[10..12].copy_from_slice(&(crc_len as u16).to_le_bytes());
    let crc = crc_oracle(&bytes[16..]);
    bytes[8..10].copy_from_slice(&crc.to_le_bytes());
    bytes[4] = bytes[..16].iter().copied().fold(0u8, u8::wrapping_add);
    bytes
}

fn mapped_directory(second: u32, crosses: bool) -> (crate::udf::fixture::MemDisc, usize) {
    use crate::udf::fixture::{MemDisc, build_file_icb, build_file_icb_ads};

    let mut disc = MemDisc::new();
    let mut sector = [0; SECTOR_BYTES];
    sector[..2].copy_from_slice(&2u16.to_le_bytes());
    disc.put_bytes(256, &sector);
    sector.fill(0);
    sector[..2].copy_from_slice(&5u16.to_le_bytes());
    sector[188..192].copy_from_slice(&128u32.to_le_bytes());
    disc.put_bytes(32, &sector);
    sector.fill(0);
    sector[..2].copy_from_slice(&6u16.to_le_bytes());
    sector[268..272].copy_from_slice(&2u32.to_le_bytes());
    sector[440..442].copy_from_slice(&[1, 6]);
    sector[446..448].copy_from_slice(&[2, 64]);
    sector[451..474].copy_from_slice(b"*UDF Metadata Partition");
    disc.put_bytes(33, &sector);
    sector.fill(0);
    sector[..2].copy_from_slice(&8u16.to_le_bytes());
    disc.put_bytes(34, &sector);
    disc.put_bytes(
        128,
        &build_file_icb_ads(&[(512 - 128, 32 * 2048), (second - 128, 32 * 2048)], false),
    );
    sector.fill(0);
    sector[..2].copy_from_slice(&256u16.to_le_bytes());
    sector[404..408].copy_from_slice(&1u32.to_le_bytes());
    disc.put_bytes(512, &sector);
    let root = fid("AACS", 3, 2, 2);
    disc.put_bytes(513, &build_file_icb(root.len() as u64, 2, false));
    disc.put_bytes(514, &root);
    disc.put_bytes(516, &build_file_icb(11, 2800 - 128, false));
    disc.put_bytes(517, &build_file_icb(9, 2801 - 128, false));
    disc.put_bytes(2800, b"key payload");
    disc.put_bytes(2801, b"unrelated");

    let mut directory = Vec::new();
    for i in 0..if crosses { 30 } else { 32 } {
        directory.extend(fid(&format!("padding-{i:017}"), 5, 0, 31));
    }
    if crosses {
        directory.extend(fid(&"x".repeat(37), 5, 0, 31));
    }
    let target = directory.len();
    assert_eq!(target, if crosses { 1996 } else { 2048 });
    directory.extend(fid("Unit_Key_RO.inf", 4, 0, if crosses { 31 } else { 32 }));
    disc.put_bytes(515, &build_file_icb(directory.len() as u64, 31, false));
    disc.put_bytes(543, &directory[..SECTOR_BYTES]);
    // Both locations contain plausible stale FIDs/tails. The old planner can
    // succeed while silently modifying the physical gap instead of block 32.
    disc.put_bytes(544, &directory[SECTOR_BYTES..]);
    disc.put_bytes(second, &directory[SECTOR_BYTES..]);
    (disc, target)
}

fn image(reader: &mut dyn SectorSource) -> Vec<u8> {
    let mut bytes = vec![0; 3072 * SECTOR_BYTES];
    assert_eq!(
        reader.read_sectors(0, 3072, &mut bytes, false).unwrap(),
        bytes.len()
    );
    bytes
}

fn mapped_rename(second: u32, crosses: bool) -> Vec<SectorBytePatch> {
    assert_eq!(crc_oracle(b"123456789"), 0x31c3);
    let (mut disc, target) = mapped_directory(second, crosses);
    let before = image(&mut disc);
    let fs = crate::udf::read_filesystem(&mut disc).unwrap();
    assert!(
        fs.find_dir("/AACS")
            .unwrap()
            .entries
            .iter()
            .any(|e| e.name == RULE[0].from)
    );
    assert!(fs.name_patches(&mut disc, &[]).unwrap().is_empty());
    let absent = [NameRule {
        from: "absent.inf",
        ..RULE[0]
    }];
    assert!(fs.name_patches(&mut disc, &absent).unwrap().is_empty());
    let patches = fs.name_patches(&mut disc, RULE).unwrap();
    assert!(!patches.is_empty());
    assert!(
        patches.iter().any(|p| p.lba == second),
        "target block 32 must be patched"
    );
    assert!(
        patches
            .iter()
            .all(|p| p.lba == second || (crosses && p.lba == 543))
    );

    let copy = disc.scoped(&[(0, 3072)]);
    let mut clear =
        crate::whole_disc::UnitAligned::new(copy, Vec::new()).with_name_patches(patches.clone());
    let after = image(&mut clear);
    let mut expected = before.clone();
    let expected_fid = fid(RULE[0].to, 4, 0, if crosses { 31 } else { 32 });
    for (i, &byte) in expected_fid.iter().enumerate() {
        let logical = target + i;
        let (lba, offset) = if logical < SECTOR_BYTES {
            (543, logical)
        } else {
            (second, logical - SECTOR_BYTES)
        };
        expected[lba as usize * SECTOR_BYTES + offset] = byte;
    }
    // Full-image equality checks the physical gap, payload, ICBs, unrelated
    // FIDs, partial-sector padding, and every byte outside the target FID.
    assert_eq!(after, expected);
    let mut directory = after[543 * SECTOR_BYTES..544 * SECTOR_BYTES].to_vec();
    directory.extend_from_slice(
        &after[second as usize * SECTOR_BYTES..(second as usize + 1) * SECTOR_BYTES],
    );
    let changed = &directory[target..target + expected_fid.len()];
    let crc_len = u16::from_le_bytes([changed[10], changed[11]]) as usize;
    assert_eq!(
        u16::from_le_bytes([changed[8], changed[9]]),
        crc_oracle(&changed[16..16 + crc_len])
    );
    assert_eq!(
        changed[4],
        changed[..16]
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 4)
            .fold(0u8, |sum, (_, byte)| sum.wrapping_add(*byte))
    );
    assert_eq!(
        &changed[12..16],
        &if crosses { 31u32 } else { 32u32 }.to_le_bytes()
    );
    let renamed = crate::udf::read_filesystem(&mut clear).unwrap();
    assert!(
        renamed
            .find_dir("/AACS")
            .unwrap()
            .entries
            .iter()
            .any(|e| e.name == RULE[0].to)
    );
    assert!(
        !renamed
            .find_dir("/AACS")
            .unwrap()
            .entries
            .iter()
            .any(|e| e.name == RULE[0].from)
    );
    assert_eq!(
        renamed
            .contents(&mut clear, "/AACS/Unit_Key_RO.bak")
            .unwrap(),
        b"key payload"
    );
    let mut raw = crate::whole_disc::raw_whole_disc_reader(disc);
    assert_eq!(
        image(&mut raw),
        before,
        "raw output must retain the original image"
    );
    patches
}

#[test]
fn fragmented_directory_rename_ignores_wrong_sector_decoy() {
    mapped_rename(2048, false);
}

#[test]
fn fragmented_directory_rename_maps_cross_boundary_fid_and_checksums() {
    mapped_rename(2048, true);
}

#[test]
fn contiguous_directory_rename_has_the_same_relative_patches() {
    for crosses in [false, true] {
        let contiguous = mapped_rename(544, crosses);
        let mut fragmented = mapped_rename(2048, crosses);
        for patch in &mut fragmented {
            if patch.lba == 2048 {
                patch.lba = 544;
            }
        }
        assert_eq!(fragmented, contiguous);
    }
}

const TWO_RULES: &[NameRule] = &[
    RULE[0],
    NameRule {
        dir: "/AACS",
        from: "MKB_RO.inf",
        to: "MKB_RO.bak",
    },
];

// Polynomial long division with explicit zero augmentation, independent of
// the production byte-at-a-time CRC implementation.
fn oracle_crc(bytes: &[u8]) -> u16 {
    let mut remainder = 0u32;
    for bit in bytes
        .iter()
        .flat_map(|byte| (0..8).rev().map(move |bit| (byte >> bit) & 1))
        .chain(std::iter::repeat_n(0, 16))
    {
        remainder = (remainder << 1) | u32::from(bit);
        if remainder & 0x10000 != 0 {
            remainder ^= 0x11021;
        }
    }
    remainder as u16
}

fn oracle_finish(bytes: &mut [u8], end: usize) {
    bytes[10..12].copy_from_slice(&((end - 16) as u16).to_le_bytes());
    let crc = oracle_crc(&bytes[16..end]);
    bytes[8..10].copy_from_slice(&crc.to_le_bytes());
    bytes[4] = bytes[..16]
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != 4)
        .fold(0u8, |sum, (_, byte)| sum.wrapping_add(*byte));
}

fn assert_descriptor_valid(bytes: &[u8]) {
    let crc_len = u16::from_le_bytes(bytes[10..12].try_into().unwrap()) as usize;
    assert_eq!(
        u16::from_le_bytes(bytes[8..10].try_into().unwrap()),
        oracle_crc(&bytes[16..16 + crc_len]),
        "descriptor CRC must cover the final bytes"
    );
    assert_eq!(
        bytes[4],
        bytes[..16]
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 4)
            .fold(0u8, |sum, (_, byte)| sum.wrapping_add(*byte)),
        "descriptor tag checksum"
    );
}

struct RenameFixture {
    image: Vec<u8>,
    owner_lba: u32,
    data_at: usize,
    data_len: usize,
    fid_lengths: Vec<usize>,
}

fn rename_fixture(inline_tag: Option<u16>) -> RenameFixture {
    rename_fixture_at("/AACS", inline_tag)
}

// The fixture with directory `dir` (`/AACS` or the root `/`) inline or extent-backed.
fn rename_fixture_at(dir: &str, inline_tag: Option<u16>) -> RenameFixture {
    assert_eq!(oracle_crc(b"123456789"), 0x31c3);
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("AACS")).unwrap();
    std::fs::create_dir(temp.path().join("BDMV")).unwrap();
    for name in ["Unit_Key_RO.inf", "MKB_RO.inf", "other.dat"] {
        std::fs::write(temp.path().join("AACS").join(name), name.as_bytes()).unwrap();
    }
    let mut raw = DirImage::open(temp.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    let meta_lba = fs.find_dir(dir).unwrap().meta_lba;
    let owner_lba = fs.meta_to_abs(meta_lba).unwrap();
    // One partition: a folder's list is addressed as a file's data is.
    let extents = fs.extents_abs_at(&mut raw, meta_lba).unwrap();
    assert_eq!(extents.len(), 1);
    let list = extents[0];
    let mut data = vec![0; (list.len as usize).next_multiple_of(SECTOR_BYTES)];
    let sectors = (data.len() / SECTOR_BYTES) as u16;
    raw.read_sectors(list.lba, sectors, &mut data, false)
        .unwrap();
    data.truncate(list.len as usize);
    let mut image = vec![0; raw.capacity_sectors() as usize * SECTOR_BYTES];
    for (lba, sector) in image.chunks_mut(SECTOR_BYTES).enumerate() {
        raw.read_sectors(lba as u32, 1, sector, false).unwrap();
    }
    let mut fid_lengths = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let name_len = data[pos + 19] as usize;
        let iu_len = u16::from_le_bytes(data[pos + 36..pos + 38].try_into().unwrap()) as usize;
        let len = (38 + iu_len + name_len + 3) & !3;
        fid_lengths.push(len);
        if inline_tag.is_some() {
            data[pos + 12..pos + 16].copy_from_slice(&meta_lba.to_le_bytes());
            oracle_finish(&mut data[pos..pos + len], 38 + iu_len + name_len);
        }
        assert_descriptor_valid(&data[pos..pos + len]);
        pos += len;
    }
    let data_at = if let Some(tag) = inline_tag {
        let owner_at = owner_lba as usize * SECTOR_BYTES;
        let owner = &mut image[owner_at..owner_at + SECTOR_BYTES];
        let mut inline = [0u8; SECTOR_BYTES];
        inline[..64].copy_from_slice(&owner[..64]);
        inline[0..2].copy_from_slice(&tag.to_le_bytes());
        inline[34..36].copy_from_slice(&3u16.to_le_bytes());
        if tag == 266 {
            inline[64..72].copy_from_slice(&(data.len() as u64).to_le_bytes());
        }
        let ea_at = if tag == 261 { 168 } else { 208 };
        let ea_start = ea_at + 8;
        let ad_at = ea_start + 24;
        let end = ad_at + data.len();
        inline[ea_at..ea_at + 4].copy_from_slice(&24u32.to_le_bytes());
        inline[ea_at + 4..ea_at + 8].copy_from_slice(&(data.len() as u32).to_le_bytes());
        let ea = &mut inline[ea_start..ad_at];
        ea[0..2].copy_from_slice(&262u16.to_le_bytes());
        ea[2..4].copy_from_slice(&3u16.to_le_bytes());
        ea[12..16].copy_from_slice(&meta_lba.to_le_bytes());
        ea[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
        ea[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
        oracle_finish(ea, 24);
        inline[ad_at..end].copy_from_slice(&data);
        // Bytes beyond the descriptor are deliberately nonzero, and must
        // neither enter its CRC nor be changed by the rename.
        inline[end..].fill(0xa5);
        oracle_finish(&mut inline, end);
        owner.copy_from_slice(&inline);
        assert_descriptor_valid(owner);
        owner_at + ad_at
    } else {
        list.lba as usize * SECTOR_BYTES
    };
    RenameFixture {
        image,
        owner_lba,
        data_at,
        data_len: data.len(),
        fid_lengths,
    }
}

fn assert_rename_integrity(inline_tag: Option<u16>) {
    let fixture = rename_fixture(inline_tag);
    let mut raw = crate::test_util::MemSource::new(fixture.image.clone());
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    let patches = fs.name_patches(&mut raw, TWO_RULES).unwrap();
    assert!(!patches.is_empty());
    let mut prepared =
        crate::whole_disc::UnitAligned::new(raw, Vec::new()).with_name_patches(patches.clone());
    let mut output = vec![0; fixture.image.len()];
    for (lba, sector) in output.chunks_mut(SECTOR_BYTES).enumerate() {
        prepared.read_sectors(lba as u32, 1, sector, false).unwrap();
    }
    let owner_at = fixture.owner_lba as usize * SECTOR_BYTES;
    let owner = &output[owner_at..owner_at + SECTOR_BYTES];
    assert_descriptor_valid(owner);
    let mut expected = fixture.image.clone();
    let mut pos = fixture.data_at;
    for &len in &fixture.fid_lengths {
        assert_descriptor_valid(&output[pos..pos + len]);
        let name_len = expected[pos + 19] as usize;
        let iu_len = u16::from_le_bytes(expected[pos + 36..pos + 38].try_into().unwrap()) as usize;
        let name_at = pos + 38 + iu_len;
        if let Some(rule) = TWO_RULES
            .iter()
            .find(|rule| parse_udf_name(&expected[name_at..name_at + name_len]) == rule.from)
        {
            expected[name_at + 1..name_at + name_len].copy_from_slice(rule.to.as_bytes());
            let end =
                16 + u16::from_le_bytes(expected[pos + 10..pos + 12].try_into().unwrap()) as usize;
            oracle_finish(&mut expected[pos..pos + len], end);
        }
        pos += len;
    }
    assert_eq!(pos, fixture.data_at + fixture.data_len);
    if inline_tag.is_some() {
        let end = fixture.data_at + fixture.data_len - owner_at;
        oracle_finish(&mut expected[owner_at..owner_at + SECTOR_BYTES], end);
    } else {
        assert_eq!(owner, &fixture.image[owner_at..owner_at + SECTOR_BYTES]);
        assert!(patches.iter().all(|patch| patch.lba != fixture.owner_lba));
    }
    assert_eq!(
        output, expected,
        "only names and required checksums may change"
    );
    let renamed = crate::udf::read_filesystem(&mut prepared).unwrap();
    for rule in TWO_RULES {
        assert_eq!(
            renamed
                .contents(&mut prepared, &format!("/AACS/{}", rule.to))
                .unwrap(),
            rule.from.as_bytes()
        );
    }
    assert_eq!(
        renamed.contents(&mut prepared, "/AACS/other.dat").unwrap(),
        b"other.dat"
    );
    let mut raw = crate::whole_disc::UnitAligned::new(
        crate::test_util::MemSource::new(fixture.image.clone()),
        Vec::new(),
    );
    for (lba, original) in fixture.image.chunks(SECTOR_BYTES).enumerate() {
        let mut sector = [0; SECTOR_BYTES];
        raw.read_sectors(lba as u32, 1, &mut sector, false).unwrap();
        assert_eq!(sector.as_slice(), original, "raw bytes must stay unchanged");
    }
}

const FOLDER: &[NameRule] = crate::whole_disc::DECRYPTED_NAME_RULES;

#[test]
fn bytes_past_the_information_length_do_not_stop_a_rename() {
    let mut fixture = rename_fixture_at("/", None);
    let owner = fixture.owner_lba as usize * SECTOR_BYTES;
    let tag = u16::from_le_bytes([fixture.image[owner], fixture.image[owner + 1]]);
    let ea_at = owner + if tag == 261 { 168 } else { 208 };
    let l_ea = u32::from_le_bytes(fixture.image[ea_at..ea_at + 4].try_into().unwrap());
    let ad = ea_at + 8 + l_ea as usize;
    // One whole sector recorded: the list, then padding that is no descriptor.
    fixture.image[ad..ad + 4].copy_from_slice(&2048u32.to_le_bytes());
    let list_end = fixture.data_at + fixture.data_len;
    fixture.image[list_end..fixture.data_at + SECTOR_BYTES].fill(0xEE);
    let mut raw = crate::test_util::MemSource::new(fixture.image);
    let fs = crate::udf::read_filesystem(&mut raw).expect("mount");
    let patches = fs.name_patches(&mut raw, FOLDER).expect("rename plan");
    assert!(!patches.is_empty());
}

// The product rule renames the root directory's `AACS` FID (a directory, bit 0x02) to
// `SCAA`: only that name and the checksums covering it change; every AACS file, OEM,
// reads back under `/SCAA`.
fn assert_root_folder_rename(inline_tag: Option<u16>) {
    assert_eq!(
        (FOLDER[0].dir, FOLDER[0].from, FOLDER[0].to),
        ("/", "AACS", "SCAA")
    );
    let fixture = rename_fixture_at("/", inline_tag);
    let mut raw = crate::test_util::MemSource::new(fixture.image.clone());
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    assert_eq!(fs.find_dir("/").unwrap().meta_lba, fs.root.meta_lba);
    let patches = fs.name_patches(&mut raw, FOLDER).unwrap();
    assert!(!patches.is_empty());
    let mut prepared =
        crate::whole_disc::UnitAligned::new(raw, Vec::new()).with_name_patches(patches.clone());
    let mut output = vec![0; fixture.image.len()];
    for (lba, sector) in output.chunks_mut(SECTOR_BYTES).enumerate() {
        prepared.read_sectors(lba as u32, 1, sector, false).unwrap();
    }
    let owner_at = fixture.owner_lba as usize * SECTOR_BYTES;
    assert_descriptor_valid(&output[owner_at..owner_at + SECTOR_BYTES]);
    let mut expected = fixture.image.clone();
    let mut pos = fixture.data_at;
    let mut renamed_dirs = 0;
    for &len in &fixture.fid_lengths {
        assert_descriptor_valid(&output[pos..pos + len]);
        let name_len = expected[pos + 19] as usize;
        let iu_len = u16::from_le_bytes(expected[pos + 36..pos + 38].try_into().unwrap()) as usize;
        let name_at = pos + 38 + iu_len;
        if parse_udf_name(&expected[name_at..name_at + name_len]) == "AACS" {
            assert_eq!(expected[pos + 18] & 0x02, 0x02, "AACS is a directory FID");
            renamed_dirs += 1;
            expected[name_at + 1..name_at + name_len].copy_from_slice(b"SCAA");
            let end =
                16 + u16::from_le_bytes(expected[pos + 10..pos + 12].try_into().unwrap()) as usize;
            oracle_finish(&mut expected[pos..pos + len], end);
        }
        pos += len;
    }
    assert_eq!(renamed_dirs, 1);
    if inline_tag.is_some() {
        let end = fixture.data_at + fixture.data_len - owner_at;
        oracle_finish(&mut expected[owner_at..owner_at + SECTOR_BYTES], end);
    } else {
        assert!(patches.iter().all(|patch| patch.lba != fixture.owner_lba));
    }
    assert_eq!(
        output, expected,
        "only the folder name and required checksums may change"
    );
    let renamed = crate::udf::read_filesystem(&mut prepared).unwrap();
    assert!(renamed.find_dir("/AACS").is_none());
    assert!(renamed.find_dir("/BDMV").is_some());
    for name in ["Unit_Key_RO.inf", "MKB_RO.inf", "other.dat"] {
        assert_eq!(
            renamed
                .contents(&mut prepared, &format!("/SCAA/{name}"))
                .unwrap(),
            name.as_bytes()
        );
    }
    // Done once, the rename has nothing left to do.
    assert!(
        renamed
            .name_patches(&mut prepared, FOLDER)
            .unwrap()
            .is_empty()
    );
}

// An inline root whose own FE/EFE CRC or checksum is already wrong is refused, never
// given fresh checksums over damaged bytes.
#[test]
fn an_inline_root_with_a_bad_descriptor_crc_is_refused() {
    for tag in [261, 266] {
        for fault in ["crc", "checksum"] {
            let fixture = rename_fixture_at("/", Some(tag));
            let owner_at = fixture.owner_lba as usize * SECTOR_BYTES;
            let mut image = fixture.image.clone();
            let owner = &mut image[owner_at..owner_at + SECTOR_BYTES];
            match fault {
                "crc" => {
                    owner[8] ^= 0x5a;
                    owner[4] = owner[..16]
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != 4)
                        .fold(0u8, |sum, (_, byte)| sum.wrapping_add(*byte));
                }
                _ => owner[4] ^= 1,
            }
            let mut raw = crate::test_util::MemSource::new(image);
            let fs = crate::udf::read_filesystem(&mut raw).unwrap();
            assert!(
                matches!(
                    fs.name_patches(&mut raw, FOLDER),
                    Err(Error::DiscRead { sector, .. }) if sector == fixture.owner_lba as u64
                ),
                "tag {tag} {fault}"
            );
        }
    }
}

#[test]
fn root_folder_rename_in_an_extent_backed_root() {
    assert_root_folder_rename(None);
}

#[test]
fn root_folder_rename_in_an_inline_fe_root() {
    assert_root_folder_rename(Some(261));
}

#[test]
fn root_folder_rename_in_an_inline_efe_root() {
    assert_root_folder_rename(Some(266));
}

// A root that already lists `SCAA` keeps `AACS`: the rename never makes two folders one.
#[test]
fn a_root_with_an_scaa_folder_refuses_the_folder_rename() {
    let temp = tempfile::tempdir().unwrap();
    for dir in ["AACS", "SCAA", "BDMV"] {
        std::fs::create_dir(temp.path().join(dir)).unwrap();
    }
    std::fs::write(temp.path().join("AACS/Unit_Key_RO.inf"), b"original").unwrap();
    let mut raw = DirImage::open(temp.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    assert!(matches!(
        fs.name_patches(&mut raw, FOLDER),
        Err(Error::DirNameCollision { .. })
    ));
}

// `/` names the root, the directory the folder rule edits; a root without `AACS` has no rename.
#[test]
fn find_dir_of_the_root_is_the_root() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("BDMV")).unwrap();
    let mut raw = DirImage::open(temp.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    for path in ["/", ""] {
        let root = fs.find_dir(path).expect("root");
        assert_eq!(root.meta_lba, fs.root.meta_lba);
        assert!(root.entries.iter().any(|e| e.name == "BDMV"));
    }
    assert!(fs.name_patches(&mut raw, FOLDER).unwrap().is_empty());
}

#[test]
fn inline_fe_crc_covers_two_final_renames() {
    assert_rename_integrity(Some(261));
}

#[test]
fn inline_efe_crc_covers_two_final_renames() {
    assert_rename_integrity(Some(266));
}

#[test]
fn extent_backed_rename_leaves_owner_unchanged() {
    assert_rename_integrity(None);
}

#[test]
fn inline_owner_invalid_crc_bounds_fail_only_for_an_actual_rename() {
    for tag in [261, 266] {
        let fixture = rename_fixture(Some(tag));
        let owner_at = fixture.owner_lba as usize * SECTOR_BYTES;
        let end = fixture.data_at + fixture.data_len - owner_at;
        // First runs past the declared descriptor, second past the sector.
        for crc_len in [end - 16 + 1, SECTOR_BYTES] {
            let mut image = fixture.image.clone();
            image[owner_at + 10..owner_at + 12].copy_from_slice(&(crc_len as u16).to_le_bytes());
            let mut raw = crate::test_util::MemSource::new(image);
            let fs = crate::udf::read_filesystem(&mut raw).unwrap();
            assert!(fs.name_patches(&mut raw, &[]).unwrap().is_empty());
            let absent = [NameRule {
                from: "missing.inf",
                ..RULE[0]
            }];
            assert!(fs.name_patches(&mut raw, &absent).unwrap().is_empty());
            assert!(matches!(
                fs.name_patches(&mut raw, TWO_RULES),
                Err(Error::DiscRead { sector, .. }) if sector == fixture.owner_lba as u64
            ));
        }
    }
}

#[test]
fn inline_owner_zero_crc_length_stays_omitted() {
    for tag in [261, 266] {
        let fixture = rename_fixture(Some(tag));
        let owner_at = fixture.owner_lba as usize * SECTOR_BYTES;
        let mut image = fixture.image.clone();
        oracle_finish(&mut image[owner_at..owner_at + SECTOR_BYTES], 16);
        let mut raw = crate::test_util::MemSource::new(image.clone());
        let fs = crate::udf::read_filesystem(&mut raw).unwrap();
        let patches = fs.name_patches(&mut raw, TWO_RULES).unwrap();
        for patch in patches {
            image[patch.lba as usize * SECTOR_BYTES + patch.offset] = patch.value;
        }
        assert_eq!(&image[owner_at + 8..owner_at + 12], &[0, 0, 0, 0]);
        assert_descriptor_valid(&image[owner_at..owner_at + SECTOR_BYTES]);
    }
}

#[test]
fn inline_owner_short_crc_coverage_is_preserved() {
    for tag in [261, 266] {
        let fixture = rename_fixture(Some(tag));
        let owner_at = fixture.owner_lba as usize * SECTOR_BYTES;
        let data_at = fixture.data_at - owner_at;
        // Cover just the unchanged parent FID, then a prefix ending inside
        // the first renamed name. Preserve both short declared intervals.
        for end in [
            data_at + fixture.fid_lengths[0],
            data_at + fixture.fid_lengths[0] + 47,
        ] {
            assert!(end < data_at + fixture.data_len);
            let mut image = fixture.image.clone();
            oracle_finish(&mut image[owner_at..owner_at + SECTOR_BYTES], end);
            let mut raw = crate::test_util::MemSource::new(image.clone());
            let fs = crate::udf::read_filesystem(&mut raw).unwrap();
            let patches = fs.name_patches(&mut raw, TWO_RULES).unwrap();
            for patch in patches {
                image[patch.lba as usize * SECTOR_BYTES + patch.offset] = patch.value;
            }
            assert_eq!(
                u16::from_le_bytes(image[owner_at + 10..owner_at + 12].try_into().unwrap()),
                (end - 16) as u16
            );
            assert_descriptor_valid(&image[owner_at..owner_at + SECTOR_BYTES]);
        }
    }
}

// Independent allocation layouts: the main boundary is at block 32,
// while the duplicate has boundaries at both blocks 16 and 32.
fn mirror_block(logical: u32) -> u32 {
    match logical {
        0..16 => 1500 + logical,
        16..32 => 2300 + logical - 16,
        _ => 2500 + logical - 32,
    }
}

fn duplicate_metadata(disc: &mut crate::udf::fixture::MemDisc) {
    use crate::udf::fixture::build_file_icb_ads;

    let mut lvd = [0; SECTOR_BYTES];
    read_sector(disc, 33, &mut lvd).unwrap();
    lvd[490..494].copy_from_slice(&1u32.to_le_bytes());
    lvd[504] = 1;
    disc.put_bytes(33, &lvd);
    disc.put_bytes(
        129,
        &build_file_icb_ads(
            &[
                (1500 - 128, 16 * 2048),
                (2300 - 128, 16 * 2048),
                (2500 - 128, 32 * 2048),
            ],
            false,
        ),
    );
    for logical in 0..64 {
        let main = if logical < 32 {
            512 + logical
        } else {
            2048 + logical - 32
        };
        let mut bytes = [0; SECTOR_BYTES];
        read_sector(disc, main, &mut bytes).unwrap();
        disc.put_bytes(mirror_block(logical), &bytes);
    }
}

#[test]
fn duplicated_inline_fe_and_efe_finalize_both_rules_before_projection() {
    use crate::udf::fixture::build_file_icb;

    for tag in [261u16, 266] {
        let (mut disc, _) = mapped_directory(2048, false);
        let mut data = fid("", 1, 0x0a, 3);
        let mut lengths = vec![data.len()];
        for (name, icb) in [(RULE[0].from, 4), (TWO_RULES[1].from, 6), ("other.dat", 5)] {
            let child = fid(name, icb, 0, 3);
            lengths.push(child.len());
            data.extend(child);
        }
        let mut owner = build_file_icb(data.len() as u64, 31, false);
        owner[..2].copy_from_slice(&tag.to_le_bytes());
        owner[12..16].copy_from_slice(&3u32.to_le_bytes());
        owner[34..36].copy_from_slice(&3u16.to_le_bytes());
        let ea_at = if tag == 261 { 168 } else { 208 };
        let data_at = ea_at + 8 + 24;
        let end = data_at + data.len();
        owner[ea_at..ea_at + 4].copy_from_slice(&24u32.to_le_bytes());
        owner[ea_at + 4..ea_at + 8].copy_from_slice(&(data.len() as u32).to_le_bytes());
        owner[ea_at + 8..data_at].fill(0x5a);
        owner[data_at..end].copy_from_slice(&data);
        owner[end..].fill(0xa5);
        oracle_finish(&mut owner, end);
        disc.put_bytes(515, &owner);
        disc.put_bytes(518, &build_file_icb(10, 2802 - 128, false));
        disc.put_bytes(2802, b"mkb secret");
        duplicate_metadata(&mut disc);
        let original = image(&mut disc);
        let fs = crate::udf::read_filesystem(&mut disc).unwrap();
        let patches = fs.name_patches(&mut disc, TWO_RULES).unwrap();
        let mut output = crate::whole_disc::UnitAligned::new(disc.scoped(&[(0, 3072)]), Vec::new())
            .with_name_patches(patches);
        let changed = image(&mut output);
        let mut expected = original.clone();
        let mut expected_owner = owner;
        let mut pos = data_at + lengths[0];
        for (rule, &len) in TWO_RULES.iter().zip(&lengths[1..]) {
            expected_owner[pos + 39..pos + 39 + rule.to.len()].copy_from_slice(rule.to.as_bytes());
            oracle_finish(&mut expected_owner[pos..pos + len], len);
            pos += len;
        }
        oracle_finish(&mut expected_owner, end);
        for lba in [515, mirror_block(3)] {
            let at = lba as usize * SECTOR_BYTES;
            expected[at..at + SECTOR_BYTES].copy_from_slice(&expected_owner);
            assert_descriptor_valid(&changed[at..at + SECTOR_BYTES]);
            assert_eq!(&changed[at + 12..at + 16], &3u32.to_le_bytes());
            let mut pos = at + data_at;
            for &len in &lengths {
                assert_descriptor_valid(&changed[pos..pos + len]);
                assert_eq!(&changed[pos + 12..pos + 16], &3u32.to_le_bytes());
                pos += len;
            }
        }
        assert_eq!(
            changed, expected,
            "only both names and child/parent tags may change"
        );
        let renamed = crate::udf::read_filesystem(&mut output).unwrap();
        for (name, payload) in [
            (RULE[0].to, b"key payload".as_slice()),
            (TWO_RULES[1].to, b"mkb secret".as_slice()),
            ("other.dat", b"unrelated".as_slice()),
        ] {
            assert_eq!(
                renamed
                    .contents(&mut output, &format!("/AACS/{name}"))
                    .unwrap(),
                payload
            );
        }
        assert_eq!(
            image(&mut crate::whole_disc::raw_whole_disc_reader(disc)),
            original
        );
    }
}

#[test]
fn duplicated_fragmented_cross_boundary_fid_preserves_decoy_and_logical_tags() {
    let (mut disc, target) = mapped_directory(2048, true);
    duplicate_metadata(&mut disc);
    let original = image(&mut disc);
    let fs = crate::udf::read_filesystem(&mut disc).unwrap();
    let patches = fs.name_patches(&mut disc, RULE).unwrap();
    for lba in [543, 2048, mirror_block(31), mirror_block(32)] {
        assert!(patches.iter().any(|patch| patch.lba == lba));
    }
    let mut output = crate::whole_disc::UnitAligned::new(disc.scoped(&[(0, 3072)]), Vec::new())
        .with_name_patches(patches);
    let changed = image(&mut output);
    let mut expected = original.clone();
    let renamed_fid = fid(RULE[0].to, 4, 0, 31);
    for pair in [[543, 2048], [mirror_block(31), mirror_block(32)]] {
        for (i, &byte) in renamed_fid.iter().enumerate() {
            let logical = target + i;
            expected
                [pair[logical / SECTOR_BYTES] as usize * SECTOR_BYTES + logical % SECTOR_BYTES] =
                byte;
        }
        let mut directory = changed[pair[0] as usize * SECTOR_BYTES..][..SECTOR_BYTES].to_vec();
        directory.extend_from_slice(&changed[pair[1] as usize * SECTOR_BYTES..][..SECTOR_BYTES]);
        assert_descriptor_valid(&directory[target..target + renamed_fid.len()]);
        assert_eq!(&directory[target + 12..target + 16], &31u32.to_le_bytes());
    }
    assert_eq!(
        changed, expected,
        "decoy, payload and unrelated metadata must stay exact"
    );
    let renamed = crate::udf::read_filesystem(&mut output).unwrap();
    assert_eq!(
        renamed
            .contents(&mut output, "/AACS/Unit_Key_RO.bak")
            .unwrap(),
        b"key payload"
    );
    assert_eq!(
        image(&mut crate::whole_disc::raw_whole_disc_reader(disc)),
        original
    );
}

#[test]
fn one_udf_fid_rename_serves_iso_and_folder_views_without_changing_payload() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("AACS")).unwrap();
    std::fs::create_dir(temp.path().join("BDMV")).unwrap();
    let key_bytes = b"same content under its new name";
    std::fs::write(temp.path().join("AACS/Unit_Key_RO.inf"), key_bytes).unwrap();
    std::fs::write(temp.path().join("AACS/MKB_RO.inf"), b"other file").unwrap();
    let mut raw = DirImage::open(temp.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    let patches = fs.name_patches(&mut raw, RULE).unwrap();
    assert!(!patches.is_empty());
    assert!(fs.contents(&mut raw, "/AACS/Unit_Key_RO.inf").is_ok());

    let mut clear =
        crate::whole_disc::UnitAligned::new(raw, Vec::new()).with_name_patches(patches.clone());
    let renamed = crate::udf::read_filesystem(&mut clear).unwrap();
    let aacs = renamed.find_dir("/AACS").unwrap();
    assert!(aacs.entries.iter().any(|e| e.name == "Unit_Key_RO.bak"));
    assert!(!aacs.entries.iter().any(|e| e.name == "Unit_Key_RO.inf"));
    assert_eq!(
        renamed
            .contents(&mut clear, "/AACS/Unit_Key_RO.bak")
            .unwrap(),
        key_bytes
    );
    assert_eq!(
        renamed.contents(&mut clear, "/AACS/MKB_RO.inf").unwrap(),
        b"other file"
    );
    let mut sector = [0u8; SECTOR_BYTES];
    for lba in patches.iter().map(|p| p.lba) {
        assert_eq!(
            clear.read_sectors(lba, 1, &mut sector, false).unwrap(),
            SECTOR_BYTES
        );
    }
}

#[test]
fn a_preexisting_target_refuses_the_rename_before_output() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("AACS")).unwrap();
    std::fs::create_dir(temp.path().join("BDMV")).unwrap();
    std::fs::write(temp.path().join("AACS/Unit_Key_RO.inf"), b"original").unwrap();
    std::fs::write(temp.path().join("AACS/Unit_Key_RO.bak"), b"other").unwrap();
    let mut raw = DirImage::open(temp.path()).unwrap();
    let fs = crate::udf::read_filesystem(&mut raw).unwrap();
    assert!(matches!(
        fs.name_patches(&mut raw, RULE),
        Err(Error::DirNameCollision { .. })
    ));
}
