use super::*;
use crate::test_util::mkb_record as rec;

// One stride resolver: cert, then a pre-recorded MKB's type, then index.bdmv, then UHD.
// Each later signal is consulted only when every earlier one is missing.
#[test]
fn resolve_aacs_version_ranks_cert_then_mkb_then_index() {
    let [bd, uhd21, class2] = [
        MKB_TYPE_4_PRERECORDED,
        MKB_21_CATEGORY_C,
        MKB_TYPE_10_CLASS_II,
    ]
    .map(|t| type_and_version(t, 1));
    use AacsVersion::*;
    // The certificate wins over a disagreeing MKB and index.
    assert_eq!(
        resolve_aacs_version(Some(AACS_MAJOR_BD), &uhd21, Some(true)),
        V10
    );
    assert_eq!(
        resolve_aacs_version(Some(AACS_MAJOR_UHD), &bd, Some(false)),
        V20
    );
    // No cert: the MKB type wins over a disagreeing index.
    assert_eq!(resolve_aacs_version(None, &bd, Some(true)), V10);
    assert_eq!(resolve_aacs_version(None, &uhd21, Some(false)), V21);
    // No cert, no pre-recorded MKB type: index.bdmv decides.
    assert_eq!(resolve_aacs_version(None, &[], Some(false)), V10);
    assert_eq!(resolve_aacs_version(None, &class2, Some(false)), V10);
    assert_eq!(resolve_aacs_version(None, &[], Some(true)), V20);
    // Nothing at all: UHD's 64-byte stride.
    assert_eq!(resolve_aacs_version(None, &[], None), V20);
}

/// Type-and-Version record (0x10): body = 4-byte MKBType + 4-byte version.
fn type_and_version(mkb_type: u32, version: u32) -> Vec<u8> {
    let mut body = mkb_type.to_be_bytes().to_vec();
    body.extend_from_slice(&version.to_be_bytes());
    rec(REC_TYPE_AND_VERSION, &body)
}

// The length of a record counts its 4-byte header, and all three bytes of it do.
#[test]
fn an_mkb_is_walked_record_by_record() {
    let two = [rec(0x10, &[1; 2]), rec(0x05, &[2; 4])].concat();
    let long = [rec(0x2F, &[3; 0x010C]), rec(0x2F, &[4; 0x1_0000])].concat();
    let framed = [(0, 0x10, 6), (6, 0x05, 8)];
    for (what, tail, more) in [
        ("the end of the file", &[][..], &[][..]),
        ("an end marker", &[0, 0, 0, 0, 0x99, 0, 0, 4], &[]),
        ("a length below 4", &[0x99, 0, 0, 2], &[]),
        ("a length past the end", &[0x99, 0, 0xFF, 0xFF], &[]),
        ("a cut header", &[0x99, 0], &[]),
        (
            "a record of a header alone",
            &[0x99, 0, 0, 4],
            &[(14, 0x99, 4)],
        ),
        ("type 0 with a length", &[0, 0, 0, 5, 9], &[(14, 0, 5)]),
        (
            "long records",
            &long,
            &[(14, 0x2F, 0x110), (0x11E, 0x2F, 0x1_0004)],
        ),
    ] {
        let mkb = [&two[..], tail].concat();
        let want = [&framed[..], more].concat();
        assert_eq!(mkb_records(&mkb).collect::<Vec<_>>(), want, "{what}");
        let walked = walk_mkb(&mkb);
        assert_eq!(walked.len(), want.len(), "{what}");
        for (record, (at, kind, len)) in walked.iter().zip(want) {
            assert_eq!(
                (record.offset, record.rec_type, record.rec_len),
                (at, kind, len)
            );
            assert!(record.body == mkb[at + 4..at + len], "{what}");
        }
    }
}

// Real discs have an MKB of version 1. A type that is not known is given as it is.
#[test]
fn the_type_record_gives_type_and_version() {
    for (raw, kind) in [
        (MKB_TYPE_3_RECORDABLE, MkbType::Recordable),
        (MKB_TYPE_4_PRERECORDED, MkbType::Prerecorded),
        (MKB_TYPE_10_CLASS_II, MkbType::ClassII),
        (MKB_20_CATEGORY_C, MkbType::CategoryC20),
        (MKB_21_CATEGORY_C, MkbType::CategoryC21),
        (0xDEAD_BEEF, MkbType::Other(0xDEAD_BEEF)),
    ] {
        for version in [1, 100] {
            let mkb = type_and_version(raw, version);
            assert_eq!(MkbType::from_raw(raw), kind);
            assert_eq!(mkb_type(&mkb), Some(kind));
            assert_eq!(mkb_type_raw(&mkb), Some(raw));
            assert_eq!(mkb_version(&mkb), Some(version));
        }
    }
    for none in [rec(REC_VKD_TABLE, &[0; 16]), Vec::new()] {
        assert_eq!((mkb_type(&none), mkb_type_raw(&none)), (None, None));
        assert_eq!(mkb_version(&none), None);
    }
}

#[test]
fn trim_mkb_keeps_only_the_framed_records() {
    let mut mkb = type_and_version(MKB_20_CATEGORY_C, 1);
    let content_len = mkb.len(); // the single framed record, no end marker
    mkb.extend([0x00, 0x00, 0x00, 0x00]); // end marker
    mkb.extend([0xDE; 4096]); // trailing padding past the end marker
    let trimmed = trim_mkb(mkb);
    assert_eq!(
        trimmed.len(),
        content_len,
        "trim keeps the framed records, dropping the end marker and padding"
    );
    assert!(trimmed.capacity() < 4096, "and gives their memory back");
}

// generation()/major()/is_uhd()/unit_key_stride() must agree per category:
// only Category C is UHD (2.x, 64-byte stride), and only CategoryC21 is V21.
#[test]
fn mkb_generation_stride_and_major_per_category() {
    // Category C 2.1 → V21, UHD, major 2, 64-byte stride.
    assert_eq!(MkbType::CategoryC21.generation(), AacsVersion::V21);
    assert!(MkbType::CategoryC21.is_uhd());
    // Category C 2.0 → V20, UHD, major 2, 64-byte stride.
    assert_eq!(MkbType::CategoryC20.generation(), AacsVersion::V20);
    assert!(MkbType::CategoryC20.is_uhd());
    // Everything else → V10 (BD), NOT UHD.
    for t in [
        MkbType::Recordable,
        MkbType::Prerecorded,
        MkbType::ClassII,
        MkbType::Other(0xDEAD_BEEF),
    ] {
        assert_eq!(t.generation(), AacsVersion::V10, "{t:?} is AACS 1.0");
        assert!(!t.is_uhd(), "{t:?} is not UHD");
    }

    // Stride and major are the two consumers of the generation enum.
    assert_eq!(AacsVersion::V10.unit_key_stride(), 48);
    assert_eq!(AacsVersion::V20.unit_key_stride(), 64);
    assert_eq!(AacsVersion::V21.unit_key_stride(), 64);
    assert_eq!(AacsVersion::V10.major(), AACS_MAJOR_BD);
    assert_eq!(AacsVersion::V20.major(), AACS_MAJOR_UHD);
    assert_eq!(AacsVersion::V21.major(), AACS_MAJOR_UHD);
}

// from_major is the inverse the keysource stride dispatch relies on: ONLY
// the BD major (1) is V10; every other integer takes the V20 64-byte stride.
#[test]
fn aacs_version_from_major_only_bd_is_v10() {
    assert_eq!(AacsVersion::from_major(AACS_MAJOR_BD), AacsVersion::V10);
    assert_eq!(AacsVersion::from_major(AACS_MAJOR_UHD), AacsVersion::V20);
    // Unknown majors are NOT V10 — they must not take the 48-byte stride.
    for m in [0u8, 3, 4, 255] {
        assert_eq!(
            AacsVersion::from_major(m),
            AacsVersion::V20,
            "major {m} must not select the V10 stride"
        );
        assert_eq!(AacsVersion::from_major(m).unit_key_stride(), 64);
    }
}

// `mkb_prefix_end`: the stream ends inside the prefix only where the walk stops on a header
// the prefix holds; a record or header cut by the prefix asks for the bytes it needs.
#[test]
fn prefix_end_finds_the_end_marker_or_names_the_bytes_still_needed() {
    let a = rec(0x10, &[0u8; 8]); // 12 bytes
    let b = rec(0x04, &[0xAA; 100]); // 104 bytes
    let mut mkb = [a.clone(), b.clone()].concat();
    let content = mkb.len();
    mkb.extend_from_slice(&[0, 0, 0, 0]);
    mkb.resize(content + 64, 0);
    // Whole stream and its end marker seen: the end, equal to `mkb_content_len`.
    assert_eq!(mkb_prefix_end(&mkb), Ok(content));
    assert_eq!(mkb_content_len(&mkb), content);
    // The prefix cuts record `b`: its end plus the next header are needed. The record
    // walk alone stops early here, at the end of `a`.
    let cut = &mkb[..a.len() + 50];
    assert_eq!(mkb_prefix_end(cut), Err(content + 4));
    assert_eq!(mkb_content_len(cut), a.len());
    // The prefix ends exactly after `b`, or inside the header after it: that header.
    assert_eq!(mkb_prefix_end(&mkb[..content]), Err(content + 4));
    assert_eq!(mkb_prefix_end(&mkb[..content + 2]), Err(content + 4));
    // A header that frames no record ends the stream where it stands.
    let mut bad = a.clone();
    bad.extend_from_slice(&[0x04, 0, 0, 2]);
    assert_eq!(mkb_prefix_end(&bad), Ok(a.len()));
    assert_eq!(mkb_prefix_end(&[0x04, 0, 0, 2]), Ok(0));
    assert_eq!(mkb_prefix_end(&[]), Err(4));
}

#[test]
fn walk_mkb_bounds_the_records_of_a_crafted_mkb() {
    let mkb = [0x01, 0x00, 0x00, 0x04].repeat(70_000);
    assert_eq!(walk_mkb(&mkb).len(), 65_536);
}

// A Host Revocation List record: `blocks` of (range, first host id) entries.
fn revocation_list(blocks: &[&[(u16, [u8; 6])]]) -> Vec<u8> {
    let total: usize = blocks.iter().map(|b| b.len()).sum();
    let mut body = (total as u32).to_be_bytes().to_vec();
    for block in blocks {
        body.extend((block.len() as u32).to_be_bytes());
        for (range, id) in *block {
            body.extend(range.to_be_bytes());
            body.extend(id);
        }
        body.extend([0xFF; 40]);
    }
    rec(REC_HOST_REVOCATION_LIST, &body)
}

fn host(n: u64) -> [u8; 6] {
    let b = n.to_be_bytes();
    [b[2], b[3], b[4], b[5], b[6], b[7]]
}

#[test]
fn the_host_revocation_list_names_a_range_with_both_its_ends() {
    const FIRST: u64 = 0x0000_FFFF_FFF0;
    let mut mkb = type_and_version(MKB_20_CATEGORY_C, 77);
    mkb.extend(revocation_list(&[
        &[(0, host(5)), (0x20, host(FIRST))],
        &[(0xFFFF, host(0xFFFF_FFFF_FFFF))],
    ]));
    let listed = |n| host_is_revoked(&mkb, &host(n));
    assert!(listed(5) && !listed(4) && !listed(6), "a range of one");
    assert!(listed(FIRST) && listed(FIRST + 0x20), "both ends");
    assert!(!listed(FIRST - 1) && !listed(FIRST + 0x21), "one beyond");
    assert!(
        listed(0xFFFF_FFFF_FFFF) && !listed(0),
        "the second block, and a range past the last id does not wrap"
    );
}

/// A list that is missing or does not hold what its counts claim names nobody, and never
/// reads outside the record. A whole block before the damage still counts.
#[test]
fn a_damaged_host_revocation_list_names_nobody_past_the_damage() {
    let none = type_and_version(MKB_20_CATEGORY_C, 77);
    assert!(!host_is_revoked(&none, &host(5)), "no list");
    assert!(!host_is_revoked(&[], &host(5)), "no MKB");

    let whole = revocation_list(&[&[(0, host(5))], &[(0, host(9))]]);
    let body = &whole[4..];
    for len in 0..body.len() {
        let mkb = rec(REC_HOST_REVOCATION_LIST, &body[..len]);
        // 4 (total) + 4 (count) + 8 (entry), then 40 (signature) + 4 + 8.
        assert_eq!(host_is_revoked(&mkb, &host(5)), len >= 16, "{len}");
        assert_eq!(host_is_revoked(&mkb, &host(9)), len >= 68, "{len}");
    }

    let mut huge = body.to_vec();
    huge[4..8].copy_from_slice(&u32::MAX.to_be_bytes());
    let mkb = rec(REC_HOST_REVOCATION_LIST, &huge);
    assert!(
        !host_is_revoked(&mkb, &host(5)),
        "a count beyond the record"
    );
}

/// A list's version is the MKB's (`[C]` §3.2.5.1.2); its entries are those of all its blocks.
#[test]
fn a_revocation_list_gives_its_entries_and_version() {
    let mut mkb = type_and_version(MKB_TYPE_4_PRERECORDED, 68);
    assert_eq!(host_revocation_list(&mkb), None, "no list");
    let hosts = revocation_list(&[&[(0, host(5)), (3, host(9))], &[(0, host(20))]]);
    let mut drives = revocation_list(&[&[]]);
    drives[0] = REC_DRIVE_REVOCATION_LIST;
    mkb.extend(drives);
    mkb.extend(&hosts);
    let list = |entries| {
        let version = 68;
        Some(RevocationList { version, entries })
    };
    assert_eq!(host_revocation_list(&mkb), list(3));
    assert_eq!(drive_revocation_list(&mkb), list(0), "a list of none");
    assert_eq!(host_revocation_list(&hosts), None, "no version");
}

/// A count is given only when the blocks hold what the record's total claims.
#[test]
fn a_damaged_revocation_list_has_no_count() {
    let whole = revocation_list(&[&[(0, host(5))], &[(0, host(9))]]);
    for len in 0..whole.len() - 4 {
        let mut mkb = type_and_version(MKB_TYPE_4_PRERECORDED, 68);
        mkb.extend(rec(REC_HOST_REVOCATION_LIST, &whole[4..4 + len]));
        // The signature of the last block is not needed for the count.
        assert_eq!(host_revocation_list(&mkb).is_some(), len >= 68, "{len}");
    }
    let mut mkb = type_and_version(MKB_TYPE_4_PRERECORDED, 68);
    mkb.extend(rec(REC_HOST_REVOCATION_LIST, &[0xFF; 60]));
    assert_eq!(host_revocation_list(&mkb), None);
    assert_eq!(host_revocation_list(&[0; 64]), None);
}

#[test]
fn the_entries_of_a_revocation_list_and_an_mkb_of_them_alone() {
    let mut mkb = type_and_version(MKB_TYPE_4_PRERECORDED, 68);
    mkb.extend(rec(REC_MEDIA_KEY_DATA, &[7; 32]));
    mkb.extend(revocation_list(&[
        &[(0, host(5)), (3, host(9))],
        &[(0, host(20))],
    ]));
    let ids: Vec<_> = [(0, 5), (3, 9), (0, 20)]
        .map(|(range, n)| RevokedIds {
            range,
            first: host(n),
        })
        .into();
    assert_eq!(revoked_ids(&mkb, Revoked::Hosts).as_ref(), Some(&ids));
    assert_eq!(revoked_ids(&mkb, Revoked::Drives), None);
    let excerpt = revocation_excerpt(&mkb, Revoked::Hosts).expect("excerpt");
    assert_eq!(excerpt.len(), mkb.len() - 36);
    assert_eq!(mkb_version(&excerpt), Some(68));
    assert_eq!(revoked_ids(&excerpt, Revoked::Hosts), Some(ids));
    assert_eq!(revocation_excerpt(&mkb, Revoked::Drives), None);
}
