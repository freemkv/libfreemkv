use super::test_support::{Reports, m2ts1, unmapped_paths};
use super::*;

// A wrapper that drops the list would reopen the image path to bus-encrypted bytes.
#[test]
fn unmapped_stream_files_forward_through_every_wrapper() {
    let want = ["/BDMV/STREAM/00001.m2ts"];
    let boxed: Box<dyn SectorSource> = Box::new(Reports(vec![m2ts1()]));
    assert_eq!(unmapped_paths(&boxed), want, "Box<dyn>");
    let mut r = Reports(vec![m2ts1()]);
    let dyn_ref: &mut dyn SectorSource = &mut r;
    assert_eq!(unmapped_paths(&dyn_ref), want, "&mut dyn");
    let mut r = Reports(vec![m2ts1()]);
    let buffered = crate::udf::BufferedSectorReader::new(&mut r, 1);
    assert_eq!(unmapped_paths(&buffered), want, "BufferedSectorReader");
}

/// Per spec; do not change without a spec citation proving otherwise. AACS BD Pre-recorded
/// 0.953 §3.7 Note: "PC Host shall decrypt bus-encrypted Clip AV stream file" — every
/// unlocated file is named, and none means the image may proceed.
#[test]
fn ensure_image_debussable_names_every_unmapped_file() {
    assert!(ensure_image_debussable(&Reports(Vec::new())).is_ok());
    let ssif = UnmappedStreamFile::new(
        "/BDMV/STREAM/SSIF/00003.ssif".into(),
        42,
        &Error::UdfAdChainTooLong,
    );
    let err = ensure_image_debussable(&Reports(vec![m2ts1(), ssif])).unwrap_err();
    assert_eq!(
        err.to_string(),
        "E6021: /BDMV/STREAM/00001.m2ts (E6016), /BDMV/STREAM/SSIF/00003.ssif (E6016)"
    );
}
