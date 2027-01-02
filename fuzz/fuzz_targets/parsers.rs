#![no_main]
use aacs::{cci, inf, mkb, mkb::AacsVersion, segment, segment_key::SegmentKeyTable};
use freemkv_keysources::KeyDb;
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if data.len() > 1024 * 1024 {
        return;
    }
    for major in 1..=2 {
        let version = AacsVersion::from_major(major);
        let _ = inf::parse_unit_key_ro(data, version);
        let _ = inf::parse_title_keys(data, version);
    }
    let _ = inf::parse_vtkf(data);
    let _ = inf::parse_content_cert(data);
    let _ = cci::parse_cps_unit_usage(data, AacsVersion::V10);
    let _ = mkb::host_revocation_list(data);
    let _ = mkb::drive_revocation_list(data);
    let _ = segment::parse_individual_segments(data);
    let _ = SegmentKeyTable::parse(data);
    if let Ok(text) = std::str::from_utf8(data)
        && data.len() <= 65536
    {
        let db = KeyDb::parse(text);
        let again = KeyDb::parse(&db.to_keydb_cfg());
        assert_eq!(db.disc_entries.len(), again.disc_entries.len());
    }
});
