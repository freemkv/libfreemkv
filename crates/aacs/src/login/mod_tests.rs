use super::*;

// Full success path: a self-consistent AACS 1.0 emulator proves the entry point learns
// `vid`/`bus_key`.
#[test]
fn unlock_succeeds_end_to_end() {
    let mut t = handshake::tests::DriveEmu::new();
    t.serve_data_keys = true;
    let out = Login::new()
        .with_test_v1_anchor(t.la_x, t.la_y)
        .unlock(&mut t, &[host_cert()])
        .expect("auth + VID + data-key reads all succeed");
    assert_eq!(out.vid, Some([0x5Au8; 16]));
    assert!(out.bus_key.is_some());
}

// The `read_data_key_dropped` path: auth + VID succeed but the drive serves
// no bus key (non-transport). `unlock` still reports Unlocked
// with `vid: Some` but `bus_key: None` — surfaced, not hidden.
#[test]
fn unlock_without_a_served_read_data_key_yields_vid_but_no_bus_key() {
    let mut t = handshake::tests::DriveEmu::new();
    t.serve_zero_data_keys = true; // GOOD status, all-zero key block
    let out = Login::new()
        .with_test_v1_anchor(t.la_x, t.la_y)
        .unlock(&mut t, &[host_cert()])
        .expect("auth + VID succeed even when the bus key is refused");
    assert_eq!(out.vid, Some([0x5Au8; 16]), "the VID was learned");
    assert!(
        out.bus_key.is_none(),
        "no read_data_key served ⇒ bus_key: None (reported, not faked)"
    );
}

fn host_cert() -> HostCert {
    handshake::tests::dummy_cert()
}

/// With no host certs there is nothing to authenticate with, and the transport is never touched.
#[test]
fn no_host_certs_declines() {
    struct DeadTransport;
    impl ScsiTransport for DeadTransport {
        fn execute(
            &mut self,
            _cdb: &[u8],
            _dir: DataDirection,
            _data: &mut [u8],
            _timeout_ms: u32,
        ) -> scsi::Result<ScsiResult> {
            panic!("transport must not be touched with no host certs");
        }
    }
    let r = Login::new().unlock(&mut DeadTransport, &[]);
    assert_eq!(r.unwrap_err(), CertRouteFailure::NoHostCert);
}

// `bus_key`/`vid` are key material; `Debug` must NOT print those bytes.
// MUTATION: restoring `#[derive(Debug)]` prints the raw byte arrays, so
// the marker bytes appear in the output and this test goes red.
#[test]
fn unlocked_debug_redacts_key_material() {
    let u = Unlocked {
        vid: Some([0xAB; 16]),
        bus_key: Some([0xCD; 16]),
    };
    let s = format!("{u:?}");
    // A derived Debug renders `[171, 171, ...]` (0xAB) / `[205, ...]` (0xCD).
    assert!(!s.contains("171"), "vid bytes must not appear: {s}");
    assert!(!s.contains("205"), "bus_key bytes must not appear: {s}");
    assert!(s.contains("[redacted]"), "must mark redaction: {s}");
    // Presence (Some/None) stays observable.
    assert!(s.contains("Some"), "must still show a key WAS present: {s}");
}

// `vid`/`bus_key` leave the crate in `Unlocked`; wipe them (and every
// clone) on drop. Fails to compile if the derive is removed.
#[test]
fn unlocked_and_host_cert_zeroize_on_drop() {
    fn assert_zeroize_on_drop<T: zeroize::ZeroizeOnDrop>() {}
    assert_zeroize_on_drop::<Unlocked>();
    assert_zeroize_on_drop::<HostCert>();
}

#[test]
fn a_drive_gives_its_certificate_without_a_login() {
    for bec in [true, false] {
        let mut drive = test_util::DriveEmu::with_bec(bec);
        let cert = drive_certificate(&mut drive).expect("certificate");
        assert_eq!(cert[..], drive.cert[..]);
        assert_eq!(bus_encryption_capable(&cert), bec);
        assert_eq!(drive.cdbs.len(), 1);
    }
    let mut old = scsi::mock::MockTransport::always(scsi::mock::Reply::illegal_request());
    assert_eq!(drive_certificate(&mut old), None);
}

// What a program of another crate tests with: the key it asks for is the key it gets.
#[test]
fn the_drive_for_tests_hands_its_read_data_key_over() {
    let mut drive = test_util::DriveEmu::new();
    (drive.vid, drive.read_data_key) = ([0x31; 16], Some([0x32; 16]));
    let cert = test_util::host_cert([0xFF; 6], true);
    let login = test_util::login().unlock(&mut drive, &[cert]);
    let login = login.expect("login");
    assert_eq!(login.vid, Some([0x31; 16]));
    assert_eq!(login.bus_key, Some([0x32; 16]));
}
