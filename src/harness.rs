//! Seeded robustness harness for the untrusted-input parsers.
//!
//! Every parser reached from here takes bytes that came off a disc, and this
//! crate's primary boundary is that the disc is untrusted: a malformed,
//! damaged or hostile image must never crash the library. These tests assert
//! exactly that: **the parser returns `Ok` or `Err`, and never panics.**
//! The parsers of `crates/titles` have theirs there.

#![cfg(test)]

use crate::sweep::{sweep, sweep_n};

#[test]
fn udf_name_parse_never_panics() {
    // No magic: the compression ID is the first byte and every value is legal
    // input to reject, so the "magic" is a byte the sweep will mutate anyway.
    sweep("udf_name", &[8], |b| {
        let _ = ::udf::parse_udf_name(b);
    });
}

#[test]
fn aacs_file_parsers_never_panic() {
    use crate::aacs::{cci, inf, mkb};
    // One block of Basic CCI, so the sweep reaches its data.
    let mut usage = vec![0u8; 16];
    usage[1] = 1;
    usage.extend([1, 1, 1, 0, 0, 0x84]);
    sweep("aacs_usage", &usage, |b| {
        let _ = cci::parse_cps_unit_usage(b, mkb::AacsVersion::V10);
    });
    sweep("aacs_cert", &[0x00, 0x80], |b| {
        let _ = inf::parse_content_cert(b);
    });
    // Version record, then a Host Revocation List of 48 bytes.
    let mut lists = vec![0x10, 0, 0, 12, 0, 4, 0x10, 3, 0, 0, 0, 68];
    lists.extend([0x21, 0, 0, 48, 0, 0, 0, 1, 0, 0, 0, 1]);
    sweep("aacs_revocation", &lists, |b| {
        let _ = mkb::host_revocation_list(b);
        let _ = mkb::drive_revocation_list(b);
        let _ = mkb::host_is_revoked(b, &[0, 0, 0, 0, 0, 5]);
    });
}

#[test]
fn ps_demuxer_feed_never_panics() {
    // Stateful, unlike the others: the demuxer carries a buffer across feeds.
    // Each case is fed to a FRESH demuxer, then a shared one — the shared pass
    // exercises cross-feed state: split start codes, held PES, the carry cap.
    let mut shared = crate::mux::ps::PsDemuxer::new();
    sweep("ps_demux", &[0x00, 0x00, 0x01, 0xBA], |b| {
        let mut fresh = crate::mux::ps::PsDemuxer::new();
        let _ = fresh.feed(b);
        let _ = shared.feed(b);
    });
}

#[test]
fn mkv_lacing_split_never_panics() {
    // All four lacing modes, including the reserved bit pattern.
    sweep("mkv_lacing", &[0x00], |b| {
        for lacing in 0u8..=3 {
            let _ = crate::mux::mkvstream::split_lacing(lacing, b);
        }
    });
}

/// The generators must actually differ, or the sweep is one generator run three
/// times and the coverage claim is false.
#[test]
fn the_three_generators_produce_different_inputs() {
    let mut seen: Vec<Vec<u8>> = Vec::new();
    sweep_n("probe", b"MPLS", 1, |b| seen.push(b.to_vec()));
    assert_eq!(seen.len(), 3, "one case per generator");
    assert_ne!(seen[0], seen[1], "random and magic+noise must differ");
    assert_ne!(seen[1], seen[2], "magic+noise and mutate must differ");
    assert!(
        seen[1].starts_with(b"MPLS"),
        "the magic+noise generator must actually carry the magic, or it never \
         reaches the parser body"
    );
}

/// The same seed must replay the same bytes, or a reported failure cannot be
/// reproduced and the harness is worthless as a regression tool.
#[test]
fn a_seed_replays_identically() {
    let mut a = Vec::new();
    let mut b = Vec::new();
    sweep_n("probe", b"MPLS", 4, |x| a.push(x.to_vec()));
    sweep_n("probe", b"MPLS", 4, |x| b.push(x.to_vec()));
    assert_eq!(a, b, "the same seed must produce the same cases");
}
