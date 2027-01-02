use super::*;
use crate::udf::fixture::{PART_START, dir, file_ads, file_with, mount};

// A rip reads /AACS/Unit_Key_RO.inf and the MKB through this. A file in several long
// allocation descriptors (UHD, large Blu-ray) must come whole, not cut to its first extent.
#[test]
fn read_aacs_inputs_reads_long_ad_files_in_full() {
    let files = vec![
        file_ads("Unit_Key_RO.inf", 22, &[(100, 2048), (300, 2048)], true),
        file_with("MKB_RO.inf", 23, 500, vec![0xCC; 2048], true),
    ];
    let (mut disc, fs) = mount(&dir("", 10, vec![], vec![dir("AACS", 20, files, vec![])]));
    disc.put_bytes(PART_START + 100, &[0xAA; 2048]);
    disc.put_bytes(PART_START + 300, &[0xBB; 2048]);
    let (inf, _mkb, _version) =
        Disc::read_aacs_inputs_from_reader(&mut disc, &fs).expect("both files read");
    assert_eq!(inf.len(), 4096);
    assert!(inf[..2048].iter().all(|&b| b == 0xAA));
    assert!(inf[2048..].iter().all(|&b| b == 0xBB));
}

// HD DVD keeps its AACS files under /ANY!/ (VTKF000.AACS, MKBROM.AACS), and there is no /AACS
// here: the candidates fall through to it without asking for the kind of disc.
#[test]
fn read_aacs_inputs_falls_through_to_hddvd_any_dir() {
    let mut vtkf = vec![0u8; 2048];
    vtkf[..12].copy_from_slice(b"DVD_HD_V_TKF");
    // A type-0x10 version record of AACS 1.0 (HD DVD).
    let mut mkb = vec![0u8; 2048];
    mkb[..12].copy_from_slice(&[
        0x10, 0x00, 0x00, 0x0C, 0x00, 0x04, 0x10, 0x03, 0x00, 0x00, 0x00, 0x03,
    ]);
    let files = vec![
        file_with("VTKF000.AACS", 22, 100, vtkf, true),
        file_with("MKBROM.AACS", 23, 200, mkb, true),
    ];
    let (mut disc, fs) = mount(&dir("", 10, vec![], vec![dir("ANY!", 20, files, vec![])]));
    let (inf, _mkb, _version) =
        Disc::read_aacs_inputs_from_reader(&mut disc, &fs).expect("the /ANY!/ files read");
    assert_eq!(&inf[..12], b"DVD_HD_V_TKF");
}
