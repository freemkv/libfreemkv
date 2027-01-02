use super::*;
use crate::login::scsi::mock::{MockTransport, Reply};

/// Offline self-test of every host cert in a keydb: does its AACS-LA
/// signature verify (the exact `verify_cert` check the DRIVE performs at
/// SEND KEY 0x01), and does the paired private key match the cert public
/// key? Run with e.g. `FREEMKV_KEYDB=~/Downloads/keydb.cfg cargo test
/// la_sig_selftest -- --ignored --nocapture`.
#[test]
#[ignore = "needs a local keydb.cfg via FREEMKV_KEYDB"]
fn keydb_host_certs_la_sig_selftest() {
    let path = std::env::var("FREEMKV_KEYDB").expect("set FREEMKV_KEYDB to a keydb.cfg");
    let text = std::fs::read_to_string(&path).expect("read keydb");
    let unhex = |s: &str| -> Vec<u8> {
        let s = s.trim();
        let s = s
            .strip_prefix("0x")
            .or_else(|| s.strip_prefix("0X"))
            .unwrap_or(s);
        let s: String = s.chars().filter(|c| c.is_ascii_hexdigit()).collect();
        (0..s.len() / 2)
            .map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap())
            .collect()
    };
    let mut n = 0;
    let (mut sig_ok, mut pair_ok) = (0, 0);
    for line in text.lines() {
        let l = line.trim_start();
        if l.starts_with("| HC2") || !l.starts_with("| HC") {
            continue;
        }
        let Some(pk) = l
            .split("HOST_PRIV_KEY")
            .nth(1)
            .map(|s| unhex(s.split('|').next().unwrap_or("")))
        else {
            continue;
        };
        let Some(cert) = l.split("HOST_CERT").nth(1).map(|s| {
            unhex(
                s.split(';')
                    .next()
                    .unwrap_or("")
                    .split('|')
                    .next()
                    .unwrap_or(""),
            )
        }) else {
            continue;
        };
        if pk.len() != 20 || cert.len() < 92 {
            continue;
        }
        let cert = &cert[..92];
        let hcid: String = cert[4..10].iter().map(|b| format!("{b:02x}")).collect();
        let vc = verify_cert(cert);
        let mut pk20 = [0u8; 20];
        pk20.copy_from_slice(&pk);
        let km = aacs1_keypair_matches(&pk20, cert);
        eprintln!("hcid={hcid} la_sig_verifies={vc} keypair_matches={km}");
        n += 1;
        sig_ok += vc as usize;
        pair_ok += km as usize;
    }
    eprintln!("=== {n} certs: la_sig_ok={sig_ok} keypair_ok={pair_ok} ===");
    assert!(n > 0, "no host certs parsed from {path}");
    assert_eq!(sig_ok, n, "every keydb host cert must be LA-signed");
    assert!(pair_ok >= 1, "at least one keydb pairing must be live");
}

// ── Transport-contract tests ── before these, every test here was pure
// math: nothing drove the handshake fns through a transport that could
// return `Err`/CHECK CONDITION, letting zero-filled buffers pass as data.

/// A host cert good enough to reach the SCSI steps (the crypto is exercised
/// by the math tests; these tests are about the transport contract).
///
/// The private key and the certificate's embedded public key are a genuine
/// matching pair (priv·G placed at the AACS-1.0 offsets 12/32), so the
/// step-7 self-verify guard accepts it — a mispaired fixture would now be
/// rejected before the SCSI steps under test are reached. See
/// [`mispaired_host_cert`] for the deliberately-broken counterpart.
pub(crate) fn dummy_cert() -> HostCert {
    let (private_key, px, py) = generate_host_key_pair();
    let mut certificate = vec![0u8; 92];
    certificate[0] = 0x02; // AACS 1.0 host cert type
    certificate[12..32].copy_from_slice(&px);
    certificate[32..52].copy_from_slice(&py);
    HostCert {
        private_key,
        certificate,
        private_key_v2: None,
        certificate_v2: None,
    }
}

/// A host cert whose private key does NOT match its certificate's public
/// key — the exact shape of the corrupt `ffff80000210` keydb entry (its
/// stored `pk` is a duplicate of another entry's, so `priv·G` yields the
/// wrong public key). Used to prove the step-7 self-verify guard fires.
pub(crate) fn mispaired_host_cert() -> HostCert {
    // Two independent keypairs: certificate carries keypair A's public key,
    // private_key is keypair B's secret. priv_B·G != pub_A.
    let (_priv_a, ax, ay) = generate_host_key_pair();
    let (priv_b, _bx, _by) = generate_host_key_pair();
    let mut certificate = vec![0u8; 92];
    certificate[0] = 0x02;
    certificate[12..32].copy_from_slice(&ax);
    certificate[32..52].copy_from_slice(&ay);
    HostCert {
        private_key: priv_b,
        certificate,
        private_key_v2: None,
        certificate_v2: None,
    }
}

/// A well-paired cert passes `aacs1_keypair_matches`; the mispaired one (the
/// `ffff80000210` shape) fails it. This is the exact primitive the key
/// service's host-cert health gate uses to mark a cert DEAD.
#[test]
fn keypair_matches_accepts_a_matched_pair_and_rejects_a_mispaired_one() {
    let good = dummy_cert();
    assert!(
        aacs1_keypair_matches(&good.private_key, &good.certificate),
        "priv·G must equal the cert's public key for a genuine pairing"
    );

    let bad = mispaired_host_cert();
    assert!(
        !aacs1_keypair_matches(&bad.private_key, &bad.certificate),
        "a private key that isn't the cert's must be rejected"
    );

    // Degenerate inputs never panic and are never "valid".
    assert!(!aacs1_keypair_matches(&[0u8; 20], &good.certificate));
    assert!(!aacs1_keypair_matches(
        &good.private_key,
        &good.certificate[..40]
    ));
}

/// Catches deleting the `status` check in `scsi_read`: per the transport
/// contract a CHECK CONDITION is `Ok`, so without it the step returns the
/// caller's ZERO-FILLED buffer as if the drive had sent it.
#[test]
fn scsi_read_rejects_a_check_condition_instead_of_returning_zeros() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let cdb = cdb_report_key(0, 0x01, 116);
    let e = scsi_read(&mut t, &cdb, 116).expect_err("a drive sense is not data");
    assert!(!e.is_scsi_transport_failure(), "a sense is not a bus fault");
    assert!(
        e.scsi_sense()
            .map(|s| s.is_illegal_request())
            .unwrap_or(false),
        "the parsed sense must survive"
    );
}

/// Catches deleting the length check in `scsi_read`: a GOOD status with zero
/// bytes transferred is a command that moved no data, and parsing the
/// untouched buffer yields a certificate / key point / VID made of zeros.
#[test]
fn scsi_read_rejects_a_zero_length_transfer() {
    let mut t = MockTransport::always(Reply::zero_transfer(116));
    let cdb = cdb_report_key(0, 0x01, 116);
    let e = scsi_read(&mut t, &cdb, 116).expect_err("no bytes is not a response");
    assert!(matches!(
        e,
        Error::ShortTransfer {
            expected: 116,
            got: 0,
            ..
        }
    ));
}

// Catches deleting the `status` check in `scsi_write`: a drive REFUSING
// the cert answers `Ok` + CHECK CONDITION, which must not read as sent.
#[test]
fn scsi_write_rejects_a_check_condition() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let cdb = cdb_send_key(0, 0x01, 116);
    let e = scsi_write(&mut t, &cdb, &[0u8; 116]).expect_err("a refused send is not a send");
    assert!(!e.is_scsi_transport_failure());
}

/// A transport fault propagates out of `scsi_read` unchanged so
/// `handshake_err` can preserve it.
#[test]
fn scsi_read_propagates_a_transport_fault() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let cdb = cdb_report_key(0, 0x00, 8);
    let e = scsi_read(&mut t, &cdb, 8).expect_err("dead bus");
    assert!(e.is_scsi_transport_failure());
}

// Defect-3: a dead bus must ABORT, not `continue` into every remaining
// cert with backoff (a transport fault has no sense, so the wedge check
// was false and it misreported HandshakeRejected for a replug).
#[test]
fn transport_fault_aborts_the_cert_loop_immediately() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let certs = vec![dummy_cert(), dummy_cert(), dummy_cert()];
    let started = std::time::Instant::now();
    let err = run_cert_handshake(&mut t, &certs).expect_err("dead bus");
    assert_eq!(err, CertRouteFailure::Transport);
    // 4 AGID invalidations + the AGID allocation that faulted. A second cert
    // attempt would show up as more calls AND a 1 s backoff.
    assert_eq!(t.calls(), 5, "must not try the remaining certs");
    assert!(
        // Well under the 1 s per-cert backoff this guards against; the margin is wide so
        // coverage instrumentation's slowdown cannot turn a no-backoff run into a failure.
        started.elapsed() < std::time::Duration::from_millis(900),
        "must not have slept through a per-cert backoff"
    );
}

// A drive rejecting every cert with ILLEGAL REQUEST is a credentials /
// wedge situation, NOT a dead bus: must still report HandshakeRejected
// (guards against over-correcting defect 3 into "every failure aborts").
#[test]
fn drive_rejection_is_still_handshake_rejected_not_transport() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let certs = vec![dummy_cert()];
    let err = run_cert_handshake(&mut t, &certs).expect_err("rejected");
    assert_eq!(err, CertRouteFailure::HostCertRejected);
}

// A cert-level rejection of the FIRST cert must roll on to the second,
// gated by the per-cert backoff (`idx > 0`). Pins both the retry and
// that the backoff genuinely elapses real time.
#[test]
fn a_rejected_first_cert_backs_off_and_tries_the_second() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let certs = vec![dummy_cert(), dummy_cert()];
    let started = std::time::Instant::now();
    let err = run_cert_handshake(&mut t, &certs).expect_err("both certs rejected");
    assert_eq!(err, CertRouteFailure::HostCertRejected);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(900),
        "must have slept the per-cert backoff before the second attempt"
    );
    // Each attempt issues 4 invalidations + 1 AGID alloc (which is where
    // the rejection fires) = 5 CDBs; two attempts = 10.
    assert_eq!(t.calls(), 10, "must have actually issued a second attempt");
}

/// Build a synthetic 92-byte AACS 1.0 drive/host certificate carrying
/// `(pub_x, pub_y)` at the 12/32 offsets, signed by the test LA private key
/// over cert[..52] (SHA-1), with `type_byte` at offset 0 and `flags` at
/// offset 1 (bit 0 = Bus Encryption Capable). The AACS-1.0 twin
/// of [`p256_synth_cert`], so a drive emulator can present a genuinely
/// LA-verifiable cert under a self-generated test anchor.
fn v1_synth_cert(
    type_byte: u8,
    flags: u8,
    pub_x: &[u8; 20],
    pub_y: &[u8; 20],
    la_priv: &[u8; 20],
) -> Vec<u8> {
    let mut cert = vec![0u8; 92];
    cert[0] = type_byte;
    cert[1] = flags;
    cert[12..32].copy_from_slice(pub_x);
    cert[32..52].copy_from_slice(pub_y);
    let (r, s) = ecdsa_sign(la_priv, &cert[..52]);
    cert[52..72].copy_from_slice(&r);
    cert[72..92].copy_from_slice(&s);
    cert
}

// Convenience: drive the 1.0 orchestration under a DriveEmu's self-generated
// test LA anchor (production verifies against the real anchor, which the emu
// cannot sign for). P-256 stays disabled (unused v2 anchor placeholder).
fn run_handshake_v1(
    emu: &mut DriveEmu,
    certs: &[HostCert],
) -> std::result::Result<CertHandshake, CertRouteFailure> {
    let (lax, lay) = (emu.la_x, emu.la_y);
    run_cert_handshake_with_anchors(emu, certs, (&lax, &lay), (&[0u8; 32], &[0u8; 32]), false)
}

// Defect-9: auth SUCCEEDED, then the bus died during the VID read. Must
// not return VidUnavailable unconditionally (telling the consumer to
// carry on with a dead transport) — catches dropping that branch.
#[test]
fn transport_fault_reading_the_volume_id_is_transport_not_vid_unavailable() {
    let mut t = DriveEmu::new();
    t.fault_on_vid_read = true;
    let err = run_handshake_v1(&mut t, &[dummy_cert()]).expect_err("dead bus on VID read");
    assert_eq!(err, CertRouteFailure::Transport);
}

// Counterpart: a bad-MAC VID read really is VidUnavailable — the defect-9
// fix must not turn every VID failure into a transport error (and, with no
// v2 creds, there is no P-256 path to fall through to).
#[test]
fn bad_volume_id_mac_is_still_vid_unavailable() {
    let mut t = DriveEmu::new();
    t.bad_vid_mac = true;
    let err = run_handshake_v1(&mut t, &[dummy_cert()]).expect_err("bad MAC");
    assert_eq!(err, CertRouteFailure::VidUnavailable);

    // Defect 18: the AGID we authenticated with must be released on the way
    // out, not abandoned. REPORT KEY (0xA4) with format 0x3F in CDB byte 10.
    let last = t.cdbs.last().expect("commands were issued");
    assert_eq!(last[0], crate::login::scsi::SCSI_REPORT_KEY);
    assert_eq!(last[10] & 0x3F, 0x3F, "AGID released on the failure path");
}

// Defect-6: format 0x84 has no MAC, so an all-zero response used to
// AES-decrypt to a plausible garbage bus key reported as `Ok`. Catches
// removing the all-zero guard.
#[test]
fn read_data_keys_refuses_an_all_zero_response() {
    let mut t = MockTransport::always(Reply::good(vec![0u8; 36]));
    let mut auth = AacsAuth {
        bus_key: [0x42u8; 16],
        agid: 0,
        volume_id: None,
        read_data_key: None,
        bus_encryption_capable: true,
    };
    let e = read_data_keys(&mut t, &mut auth).expect_err("zeros are not keys");
    assert_eq!(e.code(), Error::AacsDataKey.code());
    assert!(auth.read_data_key.is_none(), "no key may be recorded");
}

// A non-zero key block still decrypts and is returned — the defect-6
// guard must reject only a response the drive plainly never filled.
#[test]
fn read_data_keys_accepts_a_non_zero_response() {
    let mut resp = vec![0u8; 36];
    resp[4..20].copy_from_slice(&[0x5Au8; 16]);
    let mut t = MockTransport::always(Reply::good(resp));
    let mut auth = AacsAuth {
        bus_key: [0x42u8; 16],
        agid: 0,
        volume_id: None,
        read_data_key: None,
        bus_encryption_capable: true,
    };
    let (rdk, _wdk) = read_data_keys(&mut t, &mut auth).expect("decrypts");
    assert_eq!(auth.read_data_key, Some(rdk));
}

// BK→RDK derivation: the Read/Write Data Keys handed to the caller MUST be
// exactly AES-128-ECB-decrypt(bus_key, enc_key). Plants a known bus_key +
// wrapped keys and pins the exact unwrap (not just "a key was stored").
#[test]
fn read_data_keys_unwraps_rdk_by_ecb_decrypt_under_the_bus_key() {
    let bus_key = [0x42u8; 16];
    let enc_rdk = [0x7Bu8; 16];
    let enc_wdk = [0x7Cu8; 16];
    let mut resp = vec![0u8; 36];
    resp[4..20].copy_from_slice(&enc_rdk);
    resp[20..36].copy_from_slice(&enc_wdk);
    let mut t = MockTransport::always(Reply::good(resp));
    let mut auth = AacsAuth {
        bus_key,
        agid: 0,
        volume_id: None,
        read_data_key: None,
        bus_encryption_capable: true,
    };
    let (rdk, wdk) = read_data_keys(&mut t, &mut auth).expect("decrypts");
    assert_eq!(
        rdk,
        crate::crypto::aes_ecb_decrypt(&bus_key, &enc_rdk),
        "read_data_key must be AES-ECB-decrypt(bus_key, enc_rdk)"
    );
    assert_eq!(
        wdk,
        crate::crypto::aes_ecb_decrypt(&bus_key, &enc_wdk),
        "write_data_key must be AES-ECB-decrypt(bus_key, enc_wdk)"
    );
    assert_eq!(auth.read_data_key, Some(rdk), "the rdk must be recorded");
}

// Defect-D1: a cert type byte that's neither 0x01 nor 0x11 must be
// REJECTED at the cert-type gate, not fall through to trust the drive's
// own unverified key. `AacsCertVerify` pins it happens before any key is trusted.
#[test]
fn unknown_drive_cert_type_is_rejected_before_trusting_any_key() {
    let mut cert_resp = vec![0u8; 116];
    cert_resp[24] = 0x02; // unknown cert type (not 0x01, not 0x11)
    // A key point that WOULD ECDH-derive a bus key if step 6 were reached.
    let mut key_resp = vec![0u8; 84];
    key_resp[4..24].copy_from_slice(&EC_GX);
    key_resp[24..44].copy_from_slice(&EC_GY);
    let script = vec![
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 8]), // AGID alloc → agid 0
        Reply::good(vec![]),       // SEND KEY host cert
        Reply::good(cert_resp),    // REPORT KEY drive cert (type 0x02)
        Reply::good(key_resp),     // REPORT KEY drive key point (must NOT be trusted)
    ];
    let mut t = MockTransport::scripted(script, Reply::good(vec![0u8; 2]));
    let hc = dummy_cert();
    let err = aacs_authenticate(&mut t, &hc.private_key, &hc.certificate)
        .expect_err("an unknown cert type must be rejected, never trusted");
    assert!(
        matches!(err, Error::AacsCertVerify),
        "rejection must fire at the cert-type gate (AacsCertVerify), not fall \
             through to the step-6 key check; got {err:?}"
    );
}

// Fix 1: on the 1.0 path a type-0x11 (2.0) drive cert must be REJECTED at the
// gate — accepting it unverified used to skip the LA verify and step-6 sig yet
// run ECDH (bus-key hole). 0x11 drives route to P-256 (see HybridDrive test).
#[test]
fn type_0x11_drive_cert_is_rejected_on_the_1_0_path() {
    let mut cert_resp = vec![0u8; 116];
    cert_resp[24] = 0x11; // AACS 2.0 cert type on the 1.0 AKE
    // A generator-point drive key that WOULD ECDH-derive a bus key if the
    // (now-removed) 0x11 skip let step 6 through unverified.
    let mut key_resp = vec![0u8; 84];
    key_resp[4..24].copy_from_slice(&EC_GX);
    key_resp[24..44].copy_from_slice(&EC_GY);
    let script = vec![
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 8]), // AGID alloc → agid 0
        Reply::good(vec![]),       // SEND KEY host cert
        Reply::good(cert_resp),    // REPORT KEY drive cert (type 0x11)
        Reply::good(key_resp),     // REPORT KEY drive key point (must NOT be trusted)
    ];
    let mut t = MockTransport::scripted(script, Reply::good(vec![0u8; 2]));
    let hc = dummy_cert();
    let err = aacs_authenticate(&mut t, &hc.private_key, &hc.certificate)
        .expect_err("a 0x11 cert must be rejected on the 1.0 path, never accepted unverified");
    assert!(
        matches!(err, Error::AacsCertVerify),
        "a 0x11 cert must be rejected at the cert gate (AacsCertVerify); got {err:?}"
    );
}

// Plays the DRIVE side of a genuine AACS 1.0 handshake: type-0x01 cert signed
// by its own test LA key, step-6 signed with the cert key, same bus key as the
// host (ECDH symmetric). Auth + VID read SUCCEED, then dies on read-data-keys.
pub(crate) struct DriveEmu {
    /// Public half of the synthetic AACS 1.0 LA anchor ([`test_util`]). A test
    /// threads `la_x`/`la_y` into `run_cert_handshake_with_anchors`; the private
    /// half signs `cert` once, in `new`.
    pub(crate) la_x: [u8; 20],
    pub(crate) la_y: [u8; 20],
    /// Drive long-term (certificate) keypair: its public half is embedded in
    /// `cert`, and it signs the step-6 drive key point.
    lt_priv: [u8; 20],
    /// The 92-byte type-0x01 drive certificate (LA-signed, embeds the
    /// long-term public key).
    pub(crate) cert: Vec<u8>,
    /// Ephemeral ECDH keypair — the "drive key point" the host multiplies
    /// against, and the drive's own half of the shared bus key.
    eph_priv: [u8; 20],
    eph_x: [u8; 20],
    eph_y: [u8; 20],
    vid: [u8; 16],
    /// The Pre-recorded Media Serial Number; `None` refuses its read.
    pub(crate) serial: Option<[u8; 16]>,
    bus_key: Option<[u8; 16]>,
    /// The nonce the drive issues at step 5, which the host must sign at
    /// step 7 (over `drive_nonce || host_key_point_x || host_key_point_y`).
    drive_nonce: [u8; 20],
    /// The host nonce captured at step 4 (SEND KEY 0x01), which the drive
    /// signs at step 6 (over `host_nonce || drive_key_point`).
    host_nonce: [u8; 20],
    /// When set, the drive verifies the host's step-8 signature against
    /// this host-cert public key over the EXACT step-7 layout, and records
    /// the result in `host_sig_ok` — pinning the production signed-data
    /// layout the way a real drive checks it.
    pub(crate) host_cert_pub: Option<([u8; 20], [u8; 20])>,
    /// Result of the step-8 host-signature check (`None` until SEND KEY
    /// format 0x02 arrives, and only when `host_cert_pub` is set).
    pub(crate) host_sig_ok: Option<bool>,
    /// When set, format-0x84 (read-data-keys) is served a genuine non-zero
    /// response instead of the default dead-bus behaviour, letting
    /// `run_cert_handshake` run all the way to its `Ok` return.
    pub(crate) serve_data_keys: bool,
    /// When set, format-0x84 is served an all-ZERO (but GOOD-status)
    /// response: a non-transport `AacsDataKey` failure, so `run_cert_handshake`
    /// returns `Ok` with `read_data_key: None` + `read_data_key_err: Some` —
    /// the "auth+VID OK, drive served no bus key" path.
    pub(crate) serve_zero_data_keys: bool,
    /// When set, the VID read (format 0x80) faults the bus (transport error).
    pub(crate) fault_on_vid_read: bool,
    /// When set, the VID read returns a GOOD-status VID with a CORRUPTED MAC
    /// (Error::AacsVidMac), for the post-auth VID/MAC-failure paths.
    pub(crate) bad_vid_mac: bool,
    /// Set once the Volume ID is served: a later login is the one for the data keys.
    pub(crate) vid_read: bool,
    /// Every 92-byte host cert the host shipped at SEND KEY format 0x01
    /// (step 4) before the Volume ID was read, in order. Lets a test assert a locally-skipped cert never
    /// reached the drive at all (no wasted round-trip).
    pub(crate) certs_sent: Vec<Vec<u8>>,
    /// Reject this many initial SEND KEY format-0x01 cert-sends with a
    /// CHECK CONDITION / 6F/00 (AACS copy-protection key-exchange failure —
    /// the shape of an HRL revocation), then behave normally. Models a
    /// drive that revokes a structurally-valid host cert.
    pub(crate) revoke_cert_sends: usize,
    /// When set, the step-6 key-point signature is corrupted on the wire
    /// (a drive-side failure no host cert can fix).
    pub(crate) bad_step6_sig: bool,
    /// Answer this many initial drive-cert reads (REPORT KEY 0x01) with a
    /// GOOD-status, all-zero (type 0x00) certificate.
    pub(crate) zero_drive_cert_reads: usize,
    /// Every CDB issued, in order (lets a test assert the AGID was released).
    pub(crate) cdbs: Vec<Vec<u8>>,
}

impl DriveEmu {
    /// A Bus-Encryption-Capable drive (cert byte 1 bit 0 set).
    pub(crate) fn new() -> Self {
        Self::with_bec(true)
    }

    pub(crate) fn with_bec(bec: bool) -> Self {
        let la_priv = test_util::LA_KEY;
        let (la_x, la_y) = test_util::la_anchor();
        let (lt_priv, lt_x, lt_y) = generate_host_key_pair();
        let (eph_priv, eph_x, eph_y) = generate_host_key_pair();
        let cert = v1_synth_cert(0x01, u8::from(bec), &lt_x, &lt_y, &la_priv);
        let mut drive_nonce = [0u8; 20];
        use rand::Rng;
        rand::rng().fill_bytes(&mut drive_nonce);
        DriveEmu {
            la_x,
            la_y,
            lt_priv,
            cert,
            eph_priv,
            eph_x,
            eph_y,
            vid: [0x5Au8; 16],
            serial: None,
            bus_key: None,
            drive_nonce,
            host_nonce: [0u8; 20],
            host_cert_pub: None,
            host_sig_ok: None,
            serve_data_keys: false,
            serve_zero_data_keys: false,
            fault_on_vid_read: false,
            bad_vid_mac: false,
            vid_read: false,
            certs_sent: Vec::new(),
            revoke_cert_sends: 0,
            bad_step6_sig: false,
            zero_drive_cert_reads: 0,
            cdbs: Vec::new(),
        }
    }
}

impl ScsiTransport for DriveEmu {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> crate::login::scsi::Result<crate::login::scsi::ScsiResult> {
        self.cdbs.push(cdb.to_vec());
        let ok = |payload: Vec<u8>, data: &mut [u8]| {
            let n = payload.len().min(data.len());
            data[..n].copy_from_slice(&payload[..n]);
            Ok(crate::login::scsi::ScsiResult {
                status: 0,
                bytes_transferred: n,
                sense: [0u8; 32],
            })
        };
        match cdb[0] {
            crate::login::scsi::SCSI_REPORT_KEY => match cdb[10] & 0x3F {
                0x3F => ok(vec![0u8; 2], data), // invalidate
                0x00 => ok(vec![0u8; 8], data), // AGID alloc → agid 0
                0x01 if self.zero_drive_cert_reads > 0 => {
                    self.zero_drive_cert_reads -= 1;
                    ok(vec![0u8; 116], data)
                }
                0x01 => {
                    // drive cert (type 0x01, LA-signed) + nonce.
                    let mut r = vec![0u8; 116];
                    r[4..24].copy_from_slice(&self.drive_nonce);
                    r[24..116].copy_from_slice(&self.cert);
                    ok(r, data)
                }
                0x02 => {
                    // drive key point x[4..24], y[24..44] + a signature over
                    // host_nonce||x||y by the LONG-TERM cert key (verified
                    // host-side against cert_pub_key(drive_cert)).
                    let mut signed = [0u8; 60];
                    signed[..20].copy_from_slice(&self.host_nonce);
                    signed[20..40].copy_from_slice(&self.eph_x);
                    signed[40..60].copy_from_slice(&self.eph_y);
                    let (sr, mut ss) = ecdsa_sign(&self.lt_priv, &signed);
                    if self.bad_step6_sig {
                        ss[19] ^= 0xFF;
                    }
                    let mut r = vec![0u8; 84];
                    r[4..24].copy_from_slice(&self.eph_x);
                    r[24..44].copy_from_slice(&self.eph_y);
                    r[44..64].copy_from_slice(&sr);
                    r[64..84].copy_from_slice(&ss);
                    ok(r, data)
                }
                _ => ok(vec![0u8; 2], data),
            },
            crate::login::scsi::SCSI_SEND_KEY => {
                if cdb[10] & 0x3F == 0x01 {
                    // Step 4: host cert + nonce. Capture the host nonce (the
                    // drive signs it at step 6) and record the cert bytes so a
                    // test can prove a locally-skipped cert never got here.
                    self.host_nonce.copy_from_slice(&data[4..24]);
                    if !self.vid_read {
                        self.certs_sent.push(data[24..116].to_vec());
                    }
                    if self.certs_sent.len() <= self.revoke_cert_sends {
                        // Revoke this cert: CHECK CONDITION / 6F/00.
                        let mut sense = [0u8; 32];
                        sense[2] = 0x05; // ILLEGAL REQUEST
                        sense[12] = 0x6F; // copy-protection key-exchange failure
                        sense[13] = 0x00;
                        return Ok(crate::login::scsi::ScsiResult {
                            status: crate::login::scsi::SCSI_STATUS_CHECK_CONDITION,
                            bytes_transferred: 0,
                            sense,
                        });
                    }
                }
                if cdb[10] & 0x3F == 0x02 {
                    // host key point arrives in the ToDevice buffer; derive
                    // the shared bus key from the drive side (eph_priv ×
                    // host_point) — equals host_priv × drive_point.
                    let mut hx = [0u8; 20];
                    let mut hy = [0u8; 20];
                    hx.copy_from_slice(&data[4..24]);
                    hy.copy_from_slice(&data[24..44]);
                    self.bus_key = compute_bus_key(&self.eph_priv, &hx, &hy);

                    // If asked to, verify the host's signature exactly as a
                    // real drive would: over drive_nonce || host_x || host_y
                    // (the step-7 layout), using the host cert public key.
                    if let Some((hpx, hpy)) = self.host_cert_pub {
                        let mut sr = [0u8; 20];
                        let mut ss = [0u8; 20];
                        sr.copy_from_slice(&data[44..64]);
                        ss.copy_from_slice(&data[64..84]);
                        let mut signed = [0u8; 60];
                        signed[..20].copy_from_slice(&self.drive_nonce);
                        signed[20..40].copy_from_slice(&hx);
                        signed[40..60].copy_from_slice(&hy);
                        self.host_sig_ok = Some(ecdsa_verify(&hpx, &hpy, &sr, &ss, &signed));
                    }
                }
                ok(vec![], data)
            }
            crate::login::scsi::SCSI_READ_DISC_STRUCTURE => match cdb[7] {
                0x80 | 0x81 if cdb[7] == 0x80 || self.serial.is_some() => {
                    if self.fault_on_vid_read {
                        return Err(crate::login::scsi::ScsiError {
                            status: crate::login::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                            sense: None,
                        });
                    }
                    // MMC-6 4.22.4.2: the drive ends the login with this read.
                    let bus = self.bus_key.take().expect("bus key derived at step 8");
                    let id = match cdb[7] {
                        0x80 => self.vid,
                        _ => self.serial.unwrap(),
                    };
                    self.vid_read |= cdb[7] == 0x80;
                    let mut mac = aes_cmac_16(&id, &bus);
                    if self.bad_vid_mac {
                        mac[0] ^= 0xFF; // corrupt the MAC → Error::AacsVidMac
                    }
                    let mut r = vec![0u8; 36];
                    r[4..20].copy_from_slice(&id);
                    r[20..36].copy_from_slice(&mac);
                    ok(r, data)
                }
                // Format 0x84 after the login has ended, or no serial number: refused (6F/01).
                _ if self.bus_key.take().is_none() || cdb[7] == 0x81 => {
                    let mut sense = [0u8; 32];
                    (sense[2], sense[12], sense[13]) = (0x05, 0x6F, 0x01);
                    Ok(crate::login::scsi::ScsiResult {
                        status: crate::login::scsi::SCSI_STATUS_CHECK_CONDITION,
                        bytes_transferred: 0,
                        sense,
                    })
                }
                // format 0x84 read-data-keys: the bus dies here, unless
                // the test opted into a full success path.
                _ => {
                    if self.serve_zero_data_keys {
                        // GOOD status, all-zero block: read_data_keys rejects
                        // it (AacsDataKey, non-transport) → Ok with no bus key.
                        ok(vec![0u8; 36], data)
                    } else if self.serve_data_keys {
                        let mut r = vec![0u8; 36];
                        r[4..20].copy_from_slice(&[0x7Bu8; 16]); // enc read data key
                        r[20..36].copy_from_slice(&[0x7Cu8; 16]); // enc write data key
                        ok(r, data)
                    } else {
                        Err(crate::login::scsi::ScsiError {
                            status: crate::login::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                            sense: None,
                        })
                    }
                }
            },
            _ => ok(vec![0u8; 2], data),
        }
    }
}

// Defect-D5: auth + VID SUCCEED, then the bus dies on read-data-keys.
// That arm must classify `is_scsi_transport_failure()` like its VID-read
// sibling, or a dead bus renders as a successful-looking unlock.
#[test]
fn transport_fault_reading_data_keys_is_transport_not_success() {
    let mut t = DriveEmu::new();
    let err = run_handshake_v1(&mut t, &[dummy_cert()])
        .expect_err("dead bus on the read-data-keys command");
    assert_eq!(err, CertRouteFailure::Transport);
}

/// Constant-time compare must still be a CORRECT compare.
#[test]
fn ct_eq_16_matches_ordinary_equality() {
    let a = [0x11u8; 16];
    assert!(ct_eq_16(&a, &a));
    for i in 0..16 {
        let mut b = a;
        b[i] ^= 0x80;
        assert!(!ct_eq_16(&a, &b), "differs at byte {i}");
    }
}

#[test]
fn handshake_err_preserves_transport_failure() {
    use crate::login::scsi::{SCSI_STATUS_CHECK_CONDITION, SCSI_STATUS_TRANSPORT_FAILURE};

    // A transport wedge mid-handshake must NOT be reported as a cert/key
    // rejection — the operator needs to see the real (replug) cause, not
    // be sent down a keydb/host-cert rabbit hole.
    let transport = Error::Scsi {
        opcode: 0xA3, // SEND KEY
        status: SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    };
    let mapped = handshake_err(transport, Error::AacsCertRejected);
    assert!(
        mapped.is_scsi_transport_failure(),
        "transport failure must be preserved, not collapsed to a cert code"
    );

    // A genuine SCSI rejection (CHECK CONDITION) IS the drive saying no, so
    // it maps to the handshake-specific code as before.
    let rejected = Error::Scsi {
        opcode: 0xA3,
        status: SCSI_STATUS_CHECK_CONDITION,
        sense: Some(crate::login::scsi::ScsiSense {
            sense_key: 0x05, // ILLEGAL REQUEST
            asc: 0x24,
            ascq: 0x00,
        }),
    };
    let mapped = handshake_err(rejected, Error::AacsCertRejected);
    assert!(matches!(mapped, Error::AacsCertRejected));
    assert!(!mapped.is_scsi_transport_failure());
}

#[test]
fn test_ec_curve_generator_on_curve() {
    // Verify G is on the curve: y² = x³ + ax + b (mod p)
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let b = BigUint::from_bytes_be(&EC_B);
    let gx = BigUint::from_bytes_be(&EC_GX);
    let gy = BigUint::from_bytes_be(&EC_GY);

    let lhs = (&gy * &gy) % &p;
    let rhs = (&gx * &gx * &gx + &a * &gx + &b) % &p;
    assert_eq!(lhs, rhs, "Generator point is not on the curve");
}

#[test]
fn test_ec_mul_identity() {
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);

    // 1 × G = G
    let result = ec_mul(&BigUint::one(), &g, &a, &p);
    assert_eq!(result.x, g.x);
    assert_eq!(result.y, g.y);
}

#[test]
fn test_ec_mul_order() {
    // n × G = O (point at infinity)
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let n = BigUint::from_bytes_be(&EC_N);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);

    let result = ec_mul(&n, &g, &a, &p);
    assert!(result.infinity, "n × G should be point at infinity");
}

#[test]
fn test_ecdsa_sign_verify() {
    // Generate a key pair and test sign/verify
    let (priv_key, pub_x, pub_y) = generate_host_key_pair();
    let data = b"test data for AACS ECDSA";

    let (sig_r, sig_s) = ecdsa_sign(&priv_key, data);
    assert!(
        ecdsa_verify(&pub_x, &pub_y, &sig_r, &sig_s, data),
        "ECDSA signature should verify"
    );

    // Verify with wrong data fails
    assert!(
        !ecdsa_verify(&pub_x, &pub_y, &sig_r, &sig_s, b"wrong data"),
        "ECDSA should fail with wrong data"
    );
}

#[test]
fn test_ecdh_shared_secret() {
    // Two parties should derive the same shared point
    let _p = BigUint::from_bytes_be(&EC_P);
    let _a = BigUint::from_bytes_be(&EC_A);
    let _g = EcPoint::from_bytes(&EC_GX, &EC_GY);

    let (priv_a, pub_ax, pub_ay) = generate_host_key_pair();
    let (priv_b, pub_bx, pub_by) = generate_host_key_pair();

    // A computes: priv_a × pub_B
    let shared_a = compute_bus_key(&priv_a, &pub_bx, &pub_by)
        .expect("on-curve generated point must be accepted");
    // B computes: priv_b × pub_A
    let shared_b = compute_bus_key(&priv_b, &pub_ax, &pub_ay)
        .expect("on-curve generated point must be accepted");

    assert_eq!(shared_a, shared_b, "ECDH shared secrets should match");
}

#[test]
fn test_p256_generator_on_curve() {
    let p = BigUint::from_bytes_be(&P256_P);
    let a = BigUint::from_bytes_be(&P256_A);
    let b = BigUint::from_bytes_be(&P256_B);
    let gx = BigUint::from_bytes_be(&P256_GX);
    let gy = BigUint::from_bytes_be(&P256_GY);

    let lhs = (&gy * &gy) % &p;
    let rhs = (&gx * &gx * &gx + &a * &gx + &b) % &p;
    assert_eq!(lhs, rhs, "P-256 generator not on curve");
}

#[test]
fn test_p256_mul_order() {
    let p = BigUint::from_bytes_be(&P256_P);
    let a = BigUint::from_bytes_be(&P256_A);
    let n = BigUint::from_bytes_be(&P256_N);
    let g = EcPoint::from_bytes(&P256_GX, &P256_GY);

    let result = ec_mul(&n, &g, &a, &p);
    assert!(
        result.infinity,
        "n × G should be point at infinity on P-256"
    );
}

#[test]
fn test_p256_ecdsa_sign_verify() {
    let p = BigUint::from_bytes_be(&P256_P);
    let a = BigUint::from_bytes_be(&P256_A);
    let n = BigUint::from_bytes_be(&P256_N);
    let g = EcPoint::from_bytes(&P256_GX, &P256_GY);

    // Generate random P-256 key pair
    let mut priv_bytes = [0u8; 32];
    use rand::Rng;
    rand::rng().fill_bytes(&mut priv_bytes);
    let d = BigUint::from_bytes_be(&priv_bytes) % &n;
    let priv_key: [u8; 32] = to_bytes_be_padded(&d, 32).try_into().unwrap();

    let pub_point = ec_mul(&d, &g, &a, &p);
    let pub_x: Vec<u8> = to_bytes_be_padded(&pub_point.x, 32);
    let pub_y: Vec<u8> = to_bytes_be_padded(&pub_point.y, 32);

    let data = b"AACS 2.0 P-256 ECDSA test";
    let (sig_r, sig_s) = ecdsa_sign_p256(&priv_key, data);
    assert!(ecdsa_verify_p256(&pub_x, &pub_y, &sig_r, &sig_s, data));
    assert!(!ecdsa_verify_p256(&pub_x, &pub_y, &sig_r, &sig_s, b"wrong"));
}

#[test]
fn test_p256_ecdh() {
    let p = BigUint::from_bytes_be(&P256_P);
    let a = BigUint::from_bytes_be(&P256_A);
    let n = BigUint::from_bytes_be(&P256_N);
    let g = EcPoint::from_bytes(&P256_GX, &P256_GY);

    let mut pa = [0u8; 32];
    let mut pb = [0u8; 32];
    use rand::Rng;
    rand::rng().fill_bytes(&mut pa);
    rand::rng().fill_bytes(&mut pb);
    let da = BigUint::from_bytes_be(&pa) % &n;
    let db = BigUint::from_bytes_be(&pb) % &n;
    let priv_a: [u8; 32] = to_bytes_be_padded(&da, 32).try_into().unwrap();
    let priv_b: [u8; 32] = to_bytes_be_padded(&db, 32).try_into().unwrap();

    let pub_a = ec_mul(&da, &g, &a, &p);
    let pub_b = ec_mul(&db, &g, &a, &p);

    let key_a = compute_bus_key_p256(
        &priv_a,
        &to_bytes_be_padded(&pub_b.x, 32),
        &to_bytes_be_padded(&pub_b.y, 32),
    )
    .expect("on-curve generated point must be accepted");
    let key_b = compute_bus_key_p256(
        &priv_b,
        &to_bytes_be_padded(&pub_a.x, 32),
        &to_bytes_be_padded(&pub_a.y, 32),
    )
    .expect("on-curve generated point must be accepted");

    assert_eq!(key_a, key_b, "P-256 ECDH shared secrets should match");
}

#[test]
fn test_aes_cmac_deterministic() {
    // Same (data, key) must always produce the same MAC.
    let key = [
        0x2b, 0x7e, 0x15, 0x16, 0x28, 0xae, 0xd2, 0xa6, 0xab, 0xf7, 0x15, 0x88, 0x09, 0xcf, 0x4f,
        0x3c,
    ];
    let data = [0u8; 16];
    let mac1 = aes_cmac_16(&data, &key);
    let mac2 = aes_cmac_16(&data, &key);
    assert_eq!(mac1, mac2);
    assert_ne!(mac1, [0u8; 16]); // shouldn't be all zeros
}

#[test]
fn test_aes_cmac_nist_kat_full_block() {
    // NIST SP 800-38B Appendix D.1, Example 2 (Mlen = 128).
    let key = [
        0x2b, 0x7e, 0x15, 0x16, 0x28, 0xae, 0xd2, 0xa6, 0xab, 0xf7, 0x15, 0x88, 0x09, 0xcf, 0x4f,
        0x3c,
    ];
    let data = [
        0x6b, 0xc1, 0xbe, 0xe2, 0x2e, 0x40, 0x9f, 0x96, 0xe9, 0x3d, 0x7e, 0x11, 0x73, 0x93, 0x17,
        0x2a,
    ];
    let expected = [
        0x07, 0x0a, 0x16, 0xb4, 0x6b, 0x4d, 0x41, 0x44, 0xf7, 0x9b, 0xdd, 0x9d, 0xd0, 0x4a, 0x28,
        0x7c,
    ];
    let mac = aes_cmac_16(&data, &key);
    assert_eq!(mac, expected, "AES-CMAC-128 must match NIST SP 800-38B KAT");
}

#[test]
fn test_vid_mac_verify_roundtrip() {
    // Simulate the drive-side MAC, verify the host-side check accepts it,
    // then mutate VID and MAC in turn and confirm each causes a mismatch
    // (the path that yields Error::AacsVidMac in read_volume_id).
    let bus_key = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32,
        0x10,
    ];
    let vid = [
        0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
        0x88,
    ];

    // Drive returns vid + mac where mac == AES-CMAC-128(bus_key, vid).
    let drive_mac = aes_cmac_16(&vid, &bus_key);
    let calc_mac = aes_cmac_16(&vid, &bus_key);
    assert_eq!(calc_mac, drive_mac, "honest drive: MACs must match");

    // Mutate the MAC: a malicious drive that swapped VID but returned its
    // original MAC would produce a mismatch here.
    let mut bad_mac = drive_mac;
    bad_mac[0] ^= 0x01;
    assert_ne!(calc_mac, bad_mac, "mutated MAC must be rejected");

    // Mutate the VID: even one bit of VID drift produces a wildly different
    // CMAC (this is what catches a substituted VID with a stale MAC).
    let mut bad_vid = vid;
    bad_vid[15] ^= 0x01;
    let calc_for_bad_vid = aes_cmac_16(&bad_vid, &bus_key);
    assert_ne!(
        calc_for_bad_vid, drive_mac,
        "MAC over mutated VID must not match original MAC"
    );

    // Wrong bus key (e.g. handshake replayed against the wrong session)
    // also produces a different MAC over the same VID.
    let mut wrong_key = bus_key;
    wrong_key[0] ^= 0xff;
    let calc_with_wrong_key = aes_cmac_16(&vid, &wrong_key);
    assert_ne!(
        calc_with_wrong_key, drive_mac,
        "MAC under wrong bus key must not match"
    );
}

#[test]
fn test_vid_mac_all_zero_mac_rejected() {
    // Defensive: a buggy/hostile drive returning an all-zero MAC must be
    // rejected — the real MAC over any non-trivial VID is nearly never 0.
    let bus_key = [
        0x2b, 0x7e, 0x15, 0x16, 0x28, 0xae, 0xd2, 0xa6, 0xab, 0xf7, 0x15, 0x88, 0x09, 0xcf, 0x4f,
        0x3c,
    ];
    let vid = [
        0x6b, 0xc1, 0xbe, 0xe2, 0x2e, 0x40, 0x9f, 0x96, 0xe9, 0x3d, 0x7e, 0x11, 0x73, 0x93, 0x17,
        0x2a,
    ];
    let calc_mac = aes_cmac_16(&vid, &bus_key);
    assert_ne!(calc_mac, [0u8; 16], "real CMAC must not be all zeros");
}

#[test]
fn test_verify_cert_p256_short_cert_no_panic() {
    // verify_cert_p256 slices cert[68..100]/[100..132]/[..68]; a cert
    // shorter than 132 must return false, never panic. Sweep the boundary.
    for len in [0usize, 67, 68, 99, 100, 131] {
        let cert = vec![0x11u8; len];
        assert!(
            !verify_cert_p256(&cert, &AACS2_LA_PUB_X, &AACS2_LA_PUB_Y),
            "len {len} must not panic"
        );
    }
    // A 132-byte all-0x11 cert reaches verification and is rejected on its
    // (invalid) signature — still false, still no panic.
    assert!(
        !verify_cert_p256(&[0x11u8; 132], &AACS2_LA_PUB_X, &AACS2_LA_PUB_Y),
        "132-byte cert with a bogus signature must verify-false, not panic"
    );
}

#[test]
fn test_compute_bus_key_rejects_off_curve_point() {
    // An off-curve drive point must be rejected (invalid-curve guard),
    // while an on-curve point (here the generator G) is accepted.
    let (host_priv, _, _) = generate_host_key_pair();

    // On-curve: G itself.
    assert!(
        compute_bus_key(&host_priv, &EC_GX, &EC_GY).is_some(),
        "on-curve point must be accepted"
    );

    // Off-curve: G with y flipped by one bit almost never stays on the curve.
    let mut bad_y = EC_GY;
    bad_y[19] ^= 0x01;
    assert!(
        compute_bus_key(&host_priv, &EC_GX, &bad_y).is_none(),
        "off-curve point must be rejected"
    );
}

#[test]
fn test_compute_bus_key_p256_rejects_off_curve_point() {
    let (host_priv, _, _) = generate_host_key_pair_p256();

    assert!(
        compute_bus_key_p256(&host_priv, &P256_GX, &P256_GY).is_some(),
        "on-curve P-256 point must be accepted"
    );

    let mut bad_y = P256_GY;
    bad_y[31] ^= 0x01;
    assert!(
        compute_bus_key_p256(&host_priv, &P256_GX, &bad_y).is_none(),
        "off-curve P-256 point must be rejected"
    );
}

// Fix 6: a shared point at infinity must never become a bus key. host_priv ==
// n gives n·G == O, so the on-curve guard passes (G is on-curve) but the
// infinity guard must return None rather than derive an all-zero-ish key.
#[test]
fn compute_bus_key_rejects_a_shared_point_at_infinity() {
    assert!(
        compute_bus_key(&EC_N, &EC_GX, &EC_GY).is_none(),
        "n·G is the point at infinity and must yield no bus key (AACS 1.0)"
    );
    assert!(
        compute_bus_key_p256(&P256_N, &P256_GX, &P256_GY).is_none(),
        "n·G is the point at infinity and must yield no bus key (P-256)"
    );
}

// Fix 8: when NO host cert reaches the drive (empty list, or every cert
// skipped as a dead pairing), the outcome is NoUsableHostCert — a keydb/
// host-cert problem — not the HandshakeRejected a drive would have to issue.
#[test]
fn no_usable_host_cert_when_no_cert_reaches_the_drive() {
    // Empty list: never touches the drive.
    let mut t = MockTransport::always(Reply::TransportFault);
    let err = run_cert_handshake(&mut t, &[]).expect_err("no certs at all");
    assert_eq!(err, CertRouteFailure::NoUsableHostCert);
    assert_eq!(t.calls(), 0, "an empty cert list issues no SCSI command");

    // A list of only dead pairings is likewise NoUsableHostCert (all skipped
    // host-side, no drive round-trip).
    let mut t2 = MockTransport::always(Reply::illegal_request());
    let err2 = run_cert_handshake(&mut t2, &[mispaired_host_cert(), mispaired_host_cert()])
        .expect_err("only dead pairings");
    assert_eq!(err2, CertRouteFailure::NoUsableHostCert);
    assert_eq!(t2.calls(), 0, "dead pairings issue no SCSI command");
}

// `test_verify_host_cert_from_keydb` was removed (env-gated, inert, asserted
// nothing); its property is now pinned by `la_anchor_keys_are_on_curve`.
// ── Hardening additions: EC curve invariants (4a³+27b² != 0) ──

#[test]
fn aacs1_curve_is_nonsingular() {
    // A valid Weierstrass curve requires discriminant 4a³ + 27b² ≠ 0
    // (mod p). A typo in EC_A or EC_B that singularised the curve would be
    // caught here.
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let b = BigUint::from_bytes_be(&EC_B);
    let four = BigUint::from(4u32);
    let twenty_seven = BigUint::from(27u32);
    let disc = (&four * &a % &p * &a % &p * &a % &p + &twenty_seven * &b % &p * &b % &p) % &p;
    assert!(!disc.is_zero(), "AACS 1.0 curve must be nonsingular");
}

#[test]
fn p256_curve_is_nonsingular() {
    let p = BigUint::from_bytes_be(&P256_P);
    let a = BigUint::from_bytes_be(&P256_A);
    let b = BigUint::from_bytes_be(&P256_B);
    let four = BigUint::from(4u32);
    let twenty_seven = BigUint::from(27u32);
    let disc = (&four * &a % &p * &a % &p * &a % &p + &twenty_seven * &b % &p * &b % &p) % &p;
    assert!(!disc.is_zero(), "P-256 curve must be nonsingular");
}

// ── mod_inv ────────────────────────────────────────────────────────────

#[test]
fn mod_inv_round_trips() {
    // a * a⁻¹ ≡ 1 (mod m). Pin against the AACS prime.
    let m = BigUint::from_bytes_be(&EC_N);
    let a = BigUint::from(123456789u64);
    let inv = mod_inv(&a, &m).expect("inverse exists for a coprime to prime n");
    assert_eq!((&a * &inv) % &m, BigUint::one());
}

#[test]
fn mod_inv_of_one_is_one() {
    let m = BigUint::from(97u32);
    assert_eq!(mod_inv(&BigUint::one(), &m), Some(BigUint::one()));
}

// ── to_bytes_be_padded ─────────────────────────────────────────────────

#[test]
fn to_bytes_be_padded_left_pads_short_values() {
    // A small number must be left-zero-padded to the fixed width (keys are
    // fixed-size big-endian; a short value left unpadded would shift bytes).
    let n = BigUint::from(0x1234u32);
    assert_eq!(to_bytes_be_padded(&n, 20), {
        let mut v = vec![0u8; 18];
        v.extend_from_slice(&[0x12, 0x34]);
        v
    });
}

#[test]
fn to_bytes_be_padded_truncates_to_low_bytes_when_longer() {
    // When the encoding is longer than len, the low `len` bytes are kept
    // (the function slices the tail) — this is how the 256-bit ECDH x is
    // reduced to the low 128 bits for the bus key.
    let n = BigUint::from(0x0102030405u64); // 5 bytes
    assert_eq!(to_bytes_be_padded(&n, 2), vec![0x04, 0x05]);
}

// ── point_on_curve (via compute_bus_key acceptance) ────────────────────
// point_on_curve is private; exercise it through compute_bus_key, which
// calls it as the invalid-curve guard.

#[test]
fn off_curve_x_out_of_field_is_rejected() {
    // A coordinate >= p is outside the field and must be rejected before
    // the multiply (the `x >= p || y >= p` guard). Use x = p (== modulus).
    let (host_priv, _, _) = generate_host_key_pair();
    // EC_P itself as the x coordinate → x == p → out of field.
    assert!(
        compute_bus_key(&host_priv, &EC_P, &EC_GY).is_none(),
        "x == p is out of field and must be rejected"
    );
}

// ── CDB builders: REPORT KEY / SEND KEY / REPORT DISC STRUCTURE ────────

#[test]
fn cdb_report_key_layout() {
    // 0xA4 opcode; AACS key class at byte 7; BE16 length at 8/9;
    // (agid<<6)|format at byte 10. Pin the exact bit packing.
    let cdb = cdb_report_key(0b10, 0x02, 0x0054);
    assert_eq!(cdb[0], crate::login::scsi::SCSI_REPORT_KEY);
    assert_eq!(cdb[7], crate::login::scsi::AACS_KEY_CLASS);
    assert_eq!(cdb[8], 0x00);
    assert_eq!(cdb[9], 0x54);
    // agid=2 → bits 7:6 = 10b = 0x80; format 0x02 in low 6 bits.
    assert_eq!(cdb[10], 0x80 | 0x02);
}

#[test]
fn cdb_report_key_format_masked_to_6_bits() {
    // The format field is `format & 0x3F`; a value with bits 6/7 set must
    // not bleed into the AGID field. 0xFF & 0x3F == 0x3F.
    let cdb = cdb_report_key(0, 0xFF, 2);
    assert_eq!(cdb[10], 0x3F, "format must be masked to its low 6 bits");
}

#[test]
fn cdb_send_key_layout() {
    let cdb = cdb_send_key(0b11, 0x01, 116);
    assert_eq!(cdb[0], crate::login::scsi::SCSI_SEND_KEY);
    assert_eq!(cdb[7], crate::login::scsi::AACS_KEY_CLASS);
    assert_eq!(cdb[8], (116u16 >> 8) as u8);
    assert_eq!(cdb[9], (116u16 & 0xFF) as u8);
    assert_eq!(cdb[10], (0b11 << 6) | 0x01);
}

#[test]
fn cdb_report_disc_structure_layout() {
    // 0xAD opcode; byte 1 = 0x01 (Blu-ray); format at byte 7; BE16 length;
    // agid<<6 at byte 10 (no format bits here).
    let cdb = cdb_report_disc_structure(0b01, 0x80, 36);
    assert_eq!(cdb[0], crate::login::scsi::SCSI_READ_DISC_STRUCTURE);
    assert_eq!(cdb[1], 0x01);
    assert_eq!(cdb[7], 0x80);
    assert_eq!(cdb[8], 0x00);
    assert_eq!(cdb[9], 36);
    assert_eq!(cdb[10], 0b01 << 6);
}

// ── verify_cert (AACS 1.0): length guard ───────────────────────────────

#[test]
fn verify_cert_v1_rejects_short_cert_no_panic() {
    // < 92 bytes → false (the sig slices cert[52..72]/[72..92] would
    // otherwise panic). Sweep the boundary.
    for len in [0usize, 51, 52, 71, 72, 91] {
        assert!(!verify_cert(&vec![0u8; len]), "len {len} must not panic");
    }
}

#[test]
fn cert_pub_key_v1_zeroes_when_too_short() {
    // < 52 bytes → zeroed (x,y) rather than an OOB slice on cert[12..52].
    let (x, y) = cert_pub_key(&[0u8; 40]);
    assert_eq!(x, [0u8; 20]);
    assert_eq!(y, [0u8; 20]);
}

#[test]
fn cert_pub_key_v1_extracts_offsets_12_32_52() {
    // pub_x at [12..32], pub_y at [32..52]. Build a 92-byte cert with
    // distinct x/y regions.
    let mut cert = vec![0u8; 92];
    for b in &mut cert[12..32] {
        *b = 0xA1;
    }
    for b in &mut cert[32..52] {
        *b = 0xB2;
    }
    let (x, y) = cert_pub_key(&cert);
    assert_eq!(x, [0xA1u8; 20]);
    assert_eq!(y, [0xB2u8; 20]);
}

#[test]
fn cert_pub_key_p256_extracts_offsets_4_36_68() {
    // AACS 2.0 (132-byte cert): pub_x@[4..36], pub_y@[36..68]. Catches
    // regressing to the old 10-byte-header [10..42]/[42..74] offsets.
    let mut cert = vec![0u8; 132];
    for b in &mut cert[4..36] {
        *b = 0xC3;
    }
    for b in &mut cert[36..68] {
        *b = 0xD4;
    }
    let (x, y) = cert_pub_key_p256(&cert);
    assert_eq!(x, [0xC3u8; 32]);
    assert_eq!(y, [0xD4u8; 32]);
}

#[test]
fn cert_pub_key_p256_zeroes_when_too_short() {
    // < 68 bytes → zeroed, matching the verify_cert_p256 >= 132 guard's
    // safety contract (no OOB on cert[4..68]).
    let (x, y) = cert_pub_key_p256(&[0u8; 67]);
    assert_eq!(x, [0u8; 32]);
    assert_eq!(y, [0u8; 32]);
}

// ── ECDSA sign produces 20/32-byte fixed-width outputs ─────────────────

#[test]
fn ecdsa_sign_outputs_are_fixed_width_and_verify() {
    // Sign/verify already covered; assert (r,s) are full-width and
    // non-trivial, and round-trip through verify.
    let (priv_key, px, py) = generate_host_key_pair();
    let (r, s) = ecdsa_sign(&priv_key, b"payload");
    assert_ne!(r, [0u8; 20]);
    assert_ne!(s, [0u8; 20]);
    assert!(ecdsa_verify(&px, &py, &r, &s, b"payload"));
}

#[test]
fn ecdsa_verify_rejects_out_of_range_signature_components() {
    // r or s == 0, or >= n, must be rejected up front (standard ECDSA
    // range check). Use r = 0.
    let (_priv, px, py) = generate_host_key_pair();
    let zero = [0u8; 20];
    let some = [0x01u8; 20];
    assert!(
        !ecdsa_verify(&px, &py, &zero, &some, b"d"),
        "r == 0 must be rejected"
    );
    assert!(
        !ecdsa_verify(&px, &py, &some, &zero, b"d"),
        "s == 0 must be rejected"
    );
    // r == n must be rejected (>= n).
    assert!(!ecdsa_verify(&px, &py, &EC_N, &some, b"d"));
}

// ── ec_add / ec_double identities ──────────────────────────────────────

#[test]
fn ec_add_with_infinity_is_identity() {
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);
    let inf = EcPoint::infinity();
    let r1 = ec_add(&g, &inf, &a, &p);
    let r2 = ec_add(&inf, &g, &a, &p);
    assert_eq!((r1.x, r1.y), (g.x.clone(), g.y.clone()));
    assert_eq!((r2.x, r2.y), (g.x, g.y));
}

#[test]
fn ec_add_point_and_its_negation_is_infinity() {
    // P + (-P) = O. -P has y' = p - y. Same x, different y → infinity.
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);
    let neg_y = (&p - &g.y) % &p;
    let neg_g = EcPoint::new(g.x.clone(), neg_y);
    let sum = ec_add(&g, &neg_g, &a, &p);
    assert!(sum.infinity, "P + (-P) must be the point at infinity");
}

#[test]
fn ec_mul_two_g_equals_g_plus_g() {
    // 2·G via scalar mul equals ec_double(G) and ec_add(G,G).
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);
    let two = BigUint::from(2u32);
    let mul2 = ec_mul(&two, &g, &a, &p);
    let dbl = ec_double(&g, &a, &p);
    let add = ec_add(&g, &g, &a, &p);
    assert_eq!((mul2.x.clone(), mul2.y.clone()), (dbl.x, dbl.y));
    assert_eq!((mul2.x, mul2.y), (add.x, add.y));
}

// ── AES-CMAC subkey: K1 doubling with Rb=0x87 ──────────────────────────

#[test]
fn aes_cmac_full_block_changes_with_one_input_bit() {
    // A single-bit flip in the message must change the MAC (the K1 XOR +
    // encrypt is sensitive to all input bits). Pairs with the NIST KAT.
    let key = [0x2bu8; 16];
    let m1 = [0x00u8; 16];
    let mut m2 = m1;
    m2[7] ^= 0x01;
    assert_ne!(aes_cmac_16(&m1, &key), aes_cmac_16(&m2, &key));
}

// ── verify_cert_p256 boundary at exactly 132 ───────────────────────────

#[test]
fn verify_cert_p256_accepts_132_byte_length_without_panic() {
    // 132 bytes is the real cert length; slices are in-bounds, sig won't
    // verify but must NOT panic. Catches regressing the guard to 138.
    let cert = vec![0x00u8; 132];
    assert!(!verify_cert_p256(&cert, &AACS2_LA_PUB_X, &AACS2_LA_PUB_Y));
}

// On-curve guard for the LA anchors: both must satisfy y² ≡ x³+ax+b (mod
// p) and lie in the prime-order subgroup, or `point_on_curve(Q)` rejects
// every cert they sign. Reverting to the OFF-CURVE value fails this.
#[test]
fn la_anchor_keys_are_on_curve() {
    // AACS 1.0 LA key on the 160-bit curve.
    {
        let p = BigUint::from_bytes_be(&EC_P);
        let a = BigUint::from_bytes_be(&EC_A);
        let b = BigUint::from_bytes_be(&EC_B);
        let n = BigUint::from_bytes_be(&EC_N);
        let qx = BigUint::from_bytes_be(&AACS_LA_PUB_X);
        let qy = BigUint::from_bytes_be(&AACS_LA_PUB_Y);
        assert!(
            point_on_curve(&qx, &qy, &a, &b, &p),
            "AACS 1.0 LA public key is not on the curve"
        );
        let q = EcPoint::from_bytes(&AACS_LA_PUB_X, &AACS_LA_PUB_Y);
        assert!(
            ec_mul(&n, &q, &a, &p).infinity,
            "AACS 1.0 LA public key is not in the prime-order subgroup (n·Q != O)"
        );
    }
    // AACS 2.0 LA key on P-256.
    {
        let p = BigUint::from_bytes_be(&P256_P);
        let a = BigUint::from_bytes_be(&P256_A);
        let b = BigUint::from_bytes_be(&P256_B);
        let n = BigUint::from_bytes_be(&P256_N);
        let qx = BigUint::from_bytes_be(&AACS2_LA_PUB_X);
        let qy = BigUint::from_bytes_be(&AACS2_LA_PUB_Y);
        assert!(
            point_on_curve(&qx, &qy, &a, &b, &p),
            "AACS 2.0 LA public key is not on the curve"
        );
        let q = EcPoint::from_bytes(&AACS2_LA_PUB_X, &AACS2_LA_PUB_Y);
        assert!(
            ec_mul(&n, &q, &a, &p).infinity,
            "AACS 2.0 LA public key is not in the prime-order subgroup (n·Q != O)"
        );
    }
}

// End-to-end proof the landed AACS 1.0 LA anchor verifies a GENUINE
// LA-signed cert. Fixture is a real, revoked 92-byte host cert (public
// key only — safe to embed). Reverting the anchor to OFF-CURVE fails this.
#[test]
fn verify_cert_accepts_a_genuine_la_signed_host_cert() {
    // Raw hex of the 92-byte genuine host certificate.
    const CERT_HEX: &str = concat!(
        "0201005cffff80000210000068799afa84876ecf28c10d35",
        "1677898609004e1e17ccda763b16ccab290fde01acb9b8e3",
        "6ef3b58916e1f55b983eeee66ada9eeaa0645f7d7a3eb5ff",
        "3f8afa32184b173b9fc177f398257cdedf2c7617"
    );
    let cert: Vec<u8> = (0..CERT_HEX.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&CERT_HEX[i..i + 2], 16).unwrap())
        .collect();
    assert_eq!(cert.len(), 92, "fixture must be a full 92-byte cert");
    assert!(
        verify_cert(&cert),
        "the landed AACS 1.0 LA anchor must verify a genuine LA-signed cert"
    );
    // The public check has the same anchor, so only the key, another host's, is at fault.
    let mut hc = test_util::host_cert([0; 6], true);
    hc.certificate = cert;
    assert_eq!(aacs1_host_cert_fault(&hc), Some("private key"));
}

// AACS 2.0 (P-256) host-cert handshake — live-path proofs under a self-generated test LA
// keypair (no genuine 2.0 cert exists to sign with).

/// Build a synthetic 132-byte AACS 2.0 drive certificate carrying
/// `(pub_x,pub_y)`, signed by the test LA private key over cert[..68]
/// (SHA-256), with `type_byte` at offset 0.
fn p256_synth_cert(
    type_byte: u8,
    pub_x: &[u8; 32],
    pub_y: &[u8; 32],
    la_priv: &[u8; 32],
) -> Vec<u8> {
    let mut cert = vec![0u8; 132];
    cert[0] = type_byte;
    cert[1] = 0x00; // version
    cert[4..36].copy_from_slice(pub_x);
    cert[36..68].copy_from_slice(pub_y);
    let (r, s) = ecdsa_sign_p256(la_priv, &cert[..68]);
    cert[68..100].copy_from_slice(&r);
    cert[100..132].copy_from_slice(&s);
    cert
}

// A validly-signed synthetic 2.0 cert VERIFIES under its test LA anchor,
// its pubkey extracts, and a matching-key signature round-trips. A
// one-bit flip in the LA signature makes verification FALSE.
#[test]
fn p256_synthetic_la_signed_cert_verifies_and_extracts() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_priv, drive_x, drive_y) = generate_host_key_pair_p256();
    let cert = p256_synth_cert(0x11, &drive_x, &drive_y, &la_priv);

    // (a) accepted under the LA anchor that signed it.
    assert!(
        verify_cert_p256(&cert, &la_x, &la_y),
        "a genuine LA-signed 2.0 cert must verify"
    );
    // Extracted pub key is the one we embedded.
    let (px, py) = cert_pub_key_p256(&cert);
    assert_eq!(px, drive_x);
    assert_eq!(py, drive_y);
    // The embedded key really signs (drive-key-message shape).
    let msg = b"host_nonce||drive_key_point";
    let (r, s) = ecdsa_sign_p256(&drive_priv, msg);
    assert!(ecdsa_verify_p256(&px, &py, &r, &s, msg));

    // (b) a corrupted LA signature verifies FALSE.
    let mut bad = cert.clone();
    bad[100] ^= 0x01; // flip a sig_s byte
    assert!(
        !verify_cert_p256(&bad, &la_x, &la_y),
        "a bad-signature 2.0 cert must be rejected"
    );
    // …and under the WRONG anchor even the genuine cert is rejected.
    let (_wrong_priv, wx, wy) = generate_host_key_pair_p256();
    assert!(
        !verify_cert_p256(&cert, &wx, &wy),
        "wrong anchor must reject"
    );
}

// Plays the DRIVE side of the native AACS 2.0 AKE well enough for
// `aacs2_authenticate_p256_with_anchor` to complete and derive a bus key,
// mirroring the 1.0 `DriveEmu` (same bus key on both sides, ECDH symmetric).
struct DriveEmuP256 {
    lt_priv: [u8; 32],
    eph_priv: [u8; 32],
    eph_x: [u8; 32],
    eph_y: [u8; 32],
    cert: Vec<u8>,
    /// When set, step 6 serves an OFF-CURVE key point (identity-ish) so the
    /// host's `compute_bus_key_p256` invalid-curve guard must reject it.
    off_curve_point: bool,
    /// When set, step 6's key-point signature is corrupted AFTER signing
    /// (so the signed message is genuine but the wire bytes are not) — the
    /// host's `ecdsa_verify_p256` at step 6 must reject it.
    bad_step6_sig: bool,
    host_nonce: [u8; 20],
    bus_key: Option<[u8; 16]>,
}

impl DriveEmuP256 {
    /// `cert` must embed the public half of `lt_priv` for the step-6
    /// signature to verify (the accept path); the bad-sig / wrong-type
    /// tests fail at step 5 before step 6, so the match is irrelevant there.
    fn new(lt_priv: [u8; 32], cert: Vec<u8>) -> Self {
        let (eph_priv, eph_x, eph_y) = generate_host_key_pair_p256();
        DriveEmuP256 {
            lt_priv,
            eph_priv,
            eph_x,
            eph_y,
            cert,
            off_curve_point: false,
            bad_step6_sig: false,
            host_nonce: [0u8; 20],
            bus_key: None,
        }
    }
}

impl ScsiTransport for DriveEmuP256 {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> crate::login::scsi::Result<crate::login::scsi::ScsiResult> {
        let ok = |payload: Vec<u8>, data: &mut [u8]| {
            let n = payload.len().min(data.len());
            data[..n].copy_from_slice(&payload[..n]);
            Ok(crate::login::scsi::ScsiResult {
                status: 0,
                bytes_transferred: n,
                sense: [0u8; 32],
            })
        };
        match cdb[0] {
            crate::login::scsi::SCSI_REPORT_KEY => match cdb[10] & 0x3F {
                0x3F => ok(vec![0u8; 2], data),
                0x00 => ok(vec![0u8; 8], data),
                0x01 => {
                    // drive cert + nonce (156 bytes: 4 hdr + 20 nonce + 132 cert)
                    let mut r = vec![0u8; 156];
                    r[4..24].copy_from_slice(&[0x5Au8; 20]); // drive nonce
                    r[24..156].copy_from_slice(&self.cert);
                    ok(r, data)
                }
                0x02 => {
                    // drive key point + signature over host_nonce||x||y,
                    // signed by the LONG-TERM cert key.
                    let (mut px, mut py) = (self.eph_x, self.eph_y);
                    if self.off_curve_point {
                        py[31] ^= 0x01; // almost never still on the curve
                    }
                    let mut signed = Vec::with_capacity(84);
                    signed.extend_from_slice(&self.host_nonce);
                    signed.extend_from_slice(&px);
                    signed.extend_from_slice(&py);
                    let (sr, mut ss) = ecdsa_sign_p256(&self.lt_priv, &signed);
                    if self.bad_step6_sig {
                        ss[31] ^= 0xFF; // corrupt the wire signature, not the signed message
                    }
                    let mut r = vec![0u8; 132];
                    r[4..36].copy_from_slice(&px);
                    r[36..68].copy_from_slice(&py);
                    r[68..100].copy_from_slice(&sr);
                    r[100..132].copy_from_slice(&ss);
                    // silence unused-mut when off_curve_point is false
                    let _ = (&mut px, &mut py);
                    ok(r, data)
                }
                _ => ok(vec![0u8; 2], data),
            },
            crate::login::scsi::SCSI_SEND_KEY => {
                match cdb[10] & 0x3F {
                    0x01 => {
                        // host cert + nonce arrives; capture the host nonce.
                        self.host_nonce.copy_from_slice(&data[4..24]);
                    }
                    0x02 => {
                        // host ephemeral key point arrives; derive the shared
                        // bus key from the drive side (eph_priv × host_point).
                        let mut hx = [0u8; 32];
                        let mut hy = [0u8; 32];
                        hx.copy_from_slice(&data[4..36]);
                        hy.copy_from_slice(&data[36..68]);
                        self.bus_key = compute_bus_key_p256(&self.eph_priv, &hx, &hy);
                    }
                    _ => {}
                }
                ok(vec![], data)
            }
            _ => ok(vec![0u8; 2], data),
        }
    }
}

/// THE positive live-path proof (a): a validly-signed type-0x11 drive cert
/// is ACCEPTED and the native P-256 AKE runs to completion, deriving the
/// SAME bus key on both sides.
#[test]
fn p256_ake_accepts_valid_cert_and_derives_bus_key() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_lt_priv, drive_lt_x, drive_lt_y) = generate_host_key_pair_p256();
    let cert = p256_synth_cert(0x11, &drive_lt_x, &drive_lt_y, &la_priv);
    let (host_priv, host_x, host_y) = generate_host_key_pair_p256();
    // The host cert must embed the host's own public key so the step-7
    // self-verify guard passes (the drive emulator ignores the host cert's
    // signature, so any LA key is fine to sign it).
    let host_cert = p256_synth_cert(0x11, &host_x, &host_y, &la_priv);

    let mut emu = DriveEmuP256::new(drive_lt_priv, cert);
    let (auth, guard) =
        aacs2_authenticate_p256_with_anchor(&mut emu, &host_priv, &host_cert, &la_x, &la_y)
            .expect("a genuine LA-signed 2.0 cert must complete the AKE");
    assert_eq!(guard.agid(), auth.agid, "the AGID comes back still held");
    drop(guard);
    assert_ne!(auth.bus_key, [0u8; 16], "a bus key must be derived");
    assert_eq!(
        Some(auth.bus_key),
        emu.bus_key,
        "host and drive must derive the SAME P-256 ECDH bus key"
    );
}

// Fatal-verify proof (b): a type-0x11 cert with a corrupt LA signature
// must ABORT, not log-and-continue. Reverting the `if !verify_cert_p256
// { return Err }` to the old non-fatal debug! lets this return Ok.
#[test]
fn p256_ake_bad_cert_signature_is_fatal() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_lt_priv, drive_lt_x, drive_lt_y) = generate_host_key_pair_p256();
    let mut cert = p256_synth_cert(0x11, &drive_lt_x, &drive_lt_y, &la_priv);
    cert[120] ^= 0xFF; // corrupt the LA signature (in sig_s)
    let (host_priv, _hx, _hy) = generate_host_key_pair_p256();

    let mut emu = DriveEmuP256::new(drive_lt_priv, cert);
    let err =
        aacs2_authenticate_p256_with_anchor(&mut emu, &host_priv, &[0x11u8; 132], &la_x, &la_y)
            .expect_err("a bad-signature cert must abort, never proceed");
    assert!(
        matches!(err, Error::AacsCertVerify),
        "rejection must fire at the cert-verify gate (AacsCertVerify); got {err:?}"
    );
}

// Type-gate proof (c): a cert type byte != 0x11 must be REJECTED even
// with an otherwise-valid LA signature. Removing the `!= 0x11` gate lets
// it reach step 6 and derive an attacker-choosable bus key.
#[test]
fn p256_ake_unknown_cert_type_is_rejected() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_lt_priv, drive_lt_x, drive_lt_y) = generate_host_key_pair_p256();
    // Type 0x10, but a genuinely LA-signed cert (so only the TYPE is wrong).
    let cert = p256_synth_cert(0x10, &drive_lt_x, &drive_lt_y, &la_priv);
    let (host_priv, _hx, _hy) = generate_host_key_pair_p256();

    let mut emu = DriveEmuP256::new(drive_lt_priv, cert);
    let err =
        aacs2_authenticate_p256_with_anchor(&mut emu, &host_priv, &[0x11u8; 132], &la_x, &la_y)
            .expect_err("an unexpected cert type must be rejected before any key is trusted");
    assert!(
        matches!(err, Error::AacsCertVerify),
        "rejection must fire at the cert-type gate (AacsCertVerify); got {err:?}"
    );
}

// Off-curve proof (d), AKE level: a valid cert followed by an OFF-CURVE
// drive key point at step 6 must abort at bus-key derivation
// (`compute_bus_key_p256`'s invalid-curve guard), not multiply onto a weak curve.
#[test]
fn p256_ake_off_curve_drive_point_is_rejected() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_lt_priv, drive_lt_x, drive_lt_y) = generate_host_key_pair_p256();
    let cert = p256_synth_cert(0x11, &drive_lt_x, &drive_lt_y, &la_priv);
    let (host_priv, host_x, host_y) = generate_host_key_pair_p256();
    // Host cert embeds the host pubkey so the step-7 self-verify guard
    // passes and the AKE reaches the step-9 off-curve rejection under test.
    let host_cert = p256_synth_cert(0x11, &host_x, &host_y, &la_priv);

    let mut emu = DriveEmuP256::new(drive_lt_priv, cert);
    emu.off_curve_point = true;
    let err = aacs2_authenticate_p256_with_anchor(&mut emu, &host_priv, &host_cert, &la_x, &la_y)
        .expect_err("an off-curve drive key point must abort the ECDH");
    assert!(
        matches!(err, Error::AacsKeyVerify),
        "off-curve point must be rejected at bus-key derivation; got {err:?}"
    );
}

// ECDSA-P256 pubkey validation proof, primitive level: Q=(0,0) collapses
// `u2·Q` and forges a signature with NO private key. `point_on_curve(Q)`
// stops it; the forged (r, s=1) below VERIFIES if that guard is absent.
#[test]
fn ecdsa_verify_p256_rejects_identity_key_forgery() {
    let p = BigUint::from_bytes_be(&P256_P);
    let a = BigUint::from_bytes_be(&P256_A);
    let n = BigUint::from_bytes_be(&P256_N);
    let g = EcPoint::from_bytes(&P256_GX, &P256_GY);
    use sha2::{Digest as _, Sha256};

    // Find data whose forged r (= x(u1·G) mod n, u1 = z with s=1) is EVEN, so
    // that this impl's u2·(0,0) reduces to the point at infinity and the
    // check collapses to r == x(z·G) — the exact identity-key forgery.
    let (data, r) = (0u32..100_000)
        .find_map(|ctr| {
            let d = ctr.to_le_bytes();
            let z = BigUint::from_bytes_be(&Sha256::digest(d));
            let u1 = &z % &n;
            let rr = ec_mul(&u1, &g, &a, &p).x % &n;
            (!rr.is_zero() && !rr.bit(0)).then(|| (d.to_vec(), rr))
        })
        .expect("an even forged r exists within the search bound");
    let sig_r: [u8; 32] = to_bytes_be_padded(&r, 32).try_into().unwrap();
    let mut sig_s = [0u8; 32];
    sig_s[31] = 1; // s = 1

    // Q = the identity point (0,0): with the guard it is rejected outright.
    let zero = [0u8; 32];
    assert!(
        !ecdsa_verify_p256(&zero, &zero, &sig_r, &sig_s, &data),
        "identity-key forgery must be rejected by point_on_curve(Q)"
    );

    // An off-curve Q (a real key with y flipped) is likewise rejected.
    let (_priv, mut ox, oy) = generate_host_key_pair_p256();
    ox[31] ^= 0x01;
    assert!(
        !ecdsa_verify_p256(&ox, &oy, &sig_r, &sig_s, &data),
        "off-curve Q must be rejected"
    );
}

// SANITY: `ecdsa_verify_p256` + P-256 constants + SHA-256 verify against GENUINE AACS 2.0
// material (a real Content Cert, since no AKE cert exists locally).
#[test]
fn ecdsa_verify_p256_verifies_a_genuine_aacs2_content_cert() {
    fn hx(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }
    // The published AACS 2.0 Content Certificate public key (P-256).
    let cc_x: [u8; 32] = hx("E70D49D26F45EAA736939D72882ED8FBA1607026963949970496C910EA5C9DC2")
        .try_into()
        .unwrap();
    let cc_y: [u8; 32] = hx("D1F5897CECB844014E0FB08CC76E20E8545ECC271EE46C4AEF81D9169BF84172")
        .try_into()
        .unwrap();
    // The signed region (first 168 bytes of CivilWar/Content000.cer) and the
    // 64-byte trailing signature (r‖s).
    let signed = hx(
        "108000069300030000022e5400010728800bab0300000000008600000000000000000000000000000000000000000000000000000000000000000000fb8a18a7d858edd8055017446a0e9b050e9967d612518662f4fd181cf5634951000000000000000000000000000000000000000000000000000000000000000000000001d582de9f77bd30467c56ea69e64f22859dccff826f47c0fdc69a4d1db107b6351248ba32d4c73d2e",
    );
    assert_eq!(signed.len(), 168, "signed region must be 168 bytes");
    let sig_r = hx("dd4952997dbc3948f094ed79d85db91c018fb141da4988e99db1645f68b0b1a7");
    let sig_s = hx("cb4fa07f25b6fe35685adecac25bfc9a1f1614325c2764fc14ae5984b7f65be9");
    assert!(
        ecdsa_verify_p256(&cc_x, &cc_y, &sig_r, &sig_s, &signed),
        "the P-256/SHA-256 primitive must verify a genuine AACS 2.0 content cert"
    );
    // Negative control: one flipped byte in the signed region breaks it.
    let mut tampered = signed.clone();
    tampered[0] ^= 0x01;
    assert!(
        !ecdsa_verify_p256(&cc_x, &cc_y, &sig_r, &sig_s, &tampered),
        "a tampered signed region must not verify"
    );
}

// ── EC math edge cases ── `mod_inv` returns `None`
// when `gcd(a, m) != 1`; called directly with a non-coprime pair since
// production always passes a prime curve modulus.
#[test]
fn mod_inv_returns_none_for_non_coprime_inputs() {
    let a = BigUint::from(4u32);
    let m = BigUint::from(8u32); // gcd(4, 8) = 4, no inverse exists
    assert!(mod_inv(&a, &m).is_none());
}

// `ec_add`'s `dx_inv` guard: a non-invertible x-difference must yield
// infinity, not panic or a bogus point. Only reachable with a non-prime
// modulus (real curves here use prime `p`) — a direct exercise of it.
#[test]
fn ec_add_returns_infinity_when_dx_not_invertible() {
    let a = BigUint::from(1u32);
    let p = BigUint::from(8u32); // composite modulus
    let p1 = EcPoint::new(BigUint::from(0u32), BigUint::from(1u32));
    let p2 = EcPoint::new(BigUint::from(4u32), BigUint::from(3u32)); // dx = 4, gcd(4,8)=4
    let r = ec_add(&p1, &p2, &a, &p);
    assert!(
        r.infinity,
        "a non-invertible dx must yield infinity, not a bogus point"
    );
}

/// `ec_double`'s `denom_inv` guard: same shape as above, for the
/// doubling denominator `2y`.
#[test]
fn ec_double_returns_infinity_when_denominator_not_invertible() {
    let a = BigUint::from(1u32);
    let p = BigUint::from(8u32); // composite modulus
    let pt = EcPoint::new(BigUint::from(1u32), BigUint::from(4u32)); // 2y = 8, gcd(8,8)=8
    let r = ec_double(&pt, &a, &p);
    assert!(
        r.infinity,
        "a non-invertible denominator must yield infinity"
    );
}

/// `ec_mul` with a zero scalar is the point at infinity by definition —
/// the double-and-add loop must short-circuit rather than run.
#[test]
fn ec_mul_zero_scalar_returns_infinity() {
    let a = BigUint::from_bytes_be(&EC_A);
    let p = BigUint::from_bytes_be(&EC_P);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);
    let r = ec_mul(&BigUint::zero(), &g, &a, &p);
    assert!(r.infinity);
}

// `ecdsa_verify` (AACS 1.0) rejects an off-curve public key up front,
// the same invalid-curve defence the P-256 primitive has its own test
// for, but the 1.0 primitive had none.
#[test]
fn ecdsa_verify_rejects_off_curve_public_key() {
    let (priv_key, px, py) = generate_host_key_pair();
    let (r, s) = ecdsa_sign(&priv_key, b"payload");
    // A genuinely off-curve point: flip a low byte of py.
    let mut bad_py = py;
    bad_py[19] ^= 0x01;
    assert!(
        !ecdsa_verify(&px, &bad_py, &r, &s, b"payload"),
        "an off-curve public key must be rejected before any range/pairing check"
    );
}

// ── Debug redaction ───────────────────────────────────

/// `AacsAuth`'s hand-written `Debug` must redact `bus_key` / `volume_id` /
/// `read_data_key` (key material) while still showing whether each is
/// present, and must NOT panic on a populated instance.
#[test]
fn aacs_auth_debug_redacts_key_material() {
    let auth = AacsAuth {
        bus_key: [0x11u8; 16],
        agid: 2,
        volume_id: Some([0x22u8; 16]),
        read_data_key: Some([0x33u8; 16]),
        bus_encryption_capable: true,
    };
    let s = format!("{auth:?}");
    assert!(
        s.contains("[redacted]"),
        "key material must be redacted: {s}"
    );
    assert!(!s.contains("17"), "no raw key byte (0x11=17) may leak: {s}");
    assert!(
        s.contains("agid"),
        "non-secret fields must still print: {s}"
    );
}

/// `CertHandshake`'s hand-written `Debug` likewise redacts `read_data_key`
/// and `volume_id`, and does not panic on `None`.
#[test]
fn cert_handshake_debug_redacts_key_material() {
    let ch = CertHandshake {
        volume_id: [0x44u8; 16],
        read_data_key: Some([0x55u8; 16]),
        read_data_key_err: None,
    };
    let s = format!("{ch:?}");
    assert!(
        s.contains("[redacted]"),
        "key material must be redacted: {s}"
    );

    let ch_none = CertHandshake {
        volume_id: [0u8; 16],
        read_data_key: None,
        read_data_key_err: Some(7006),
    };
    let s2 = format!("{ch_none:?}");
    assert!(s2.contains("[redacted]"));
}

// ── AACS 1.0 cert-verify gate ─────────────────────────

/// `aacs_authenticate` rejects a host cert shorter than 92 bytes before
/// issuing a single SCSI command.
#[test]
fn aacs_authenticate_v1_rejects_short_host_cert() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let priv_key = [0u8; 20];
    let err =
        aacs_authenticate(&mut t, &priv_key, &[0u8; 91]).expect_err("a 91-byte cert is too short");
    assert!(matches!(err, Error::AacsCertShort));
    assert_eq!(t.calls(), 0, "must reject before touching the transport");
}

// A type-0x01 drive cert with a bad LA signature must be rejected at the
// cert-verify gate (`AacsCertVerify` via `verify_cert`) — the type-0x01
// sibling of the type-0x11/0x02 gate tests, exercising a different branch.
#[test]
fn aacs_authenticate_v1_type01_bad_signature_is_rejected() {
    let mut cert_resp = vec![0u8; 116];
    cert_resp[24] = 0x01; // type 0x01, but the rest is all zeros: sig r=s=0
    let script = vec![
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 2]),
        Reply::good(vec![0u8; 8]), // AGID alloc
        Reply::good(vec![]),       // SEND KEY host cert
        Reply::good(cert_resp),    // REPORT KEY drive cert (type 0x01, unsigned)
    ];
    let mut t = MockTransport::scripted(script, Reply::good(vec![0u8; 2]));
    let hc = dummy_cert();
    let err = aacs_authenticate(&mut t, &hc.private_key, &hc.certificate)
        .expect_err("an unsigned type-0x01 cert must fail LA verification");
    assert!(matches!(err, Error::AacsCertVerify));
}

// ── AACS 2.0 (P-256) wiring ── the native AKE entry
// must forward a dead bus on the first step unchanged (so the orchestrator
// can classify it as a transport abort rather than a cert rejection).
#[test]
fn aacs2_authenticate_p256_wrapper_propagates_transport_fault() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let (host_priv, _hx, _hy) = generate_host_key_pair_p256();
    let err = aacs2_authenticate_p256_with_anchor(
        &mut t,
        &host_priv,
        &[0x11u8; 132],
        &AACS2_LA_PUB_X,
        &AACS2_LA_PUB_Y,
    )
    .expect_err("dead bus");
    assert!(err.is_scsi_transport_failure());
}

// Fix 3: the production P-256 (AACS 2.0) path is gated OFF while its cert
// offsets are provisional, so it can't silently mis-verify a real disc.
// Pin the gate constant; flipping it on requires a captured 2.0 test vector.
#[test]
fn aacs2_p256_is_experimental_and_disabled_in_production() {
    // black_box so clippy doesn't fold the const into a constant assertion:
    // this is a deliberate regression guard on the production default.
    let enabled = std::hint::black_box(AACS2_P256_EXPERIMENTAL);
    assert!(
        !enabled,
        "the native AACS 2.0 P-256 path must stay disabled until a captured \
             cert vector confirms the provisional offsets"
    );
}

/// `aacs2_authenticate_p256_with_anchor` rejects a host cert shorter than
/// 132 bytes before issuing a single SCSI command.
#[test]
fn aacs2_authenticate_p256_with_anchor_rejects_short_host_cert() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let (host_priv, _hx, _hy) = generate_host_key_pair_p256();
    let (_la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let err = aacs2_authenticate_p256_with_anchor(&mut t, &host_priv, &[0u8; 131], &la_x, &la_y)
        .expect_err("a 131-byte cert is too short");
    assert!(matches!(err, Error::AacsCertShort));
    assert_eq!(t.calls(), 0, "must reject before touching the transport");
}

// Step-6 signature proof, P-256 AKE: a valid cert but a corrupted
// drive key-point signature at step 6 must abort at `ecdsa_verify_p256`
// (`AacsKeyVerify`) — distinct from the cert-verify and off-curve tests.
#[test]
fn p256_ake_bad_step6_signature_is_rejected() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_lt_priv, drive_lt_x, drive_lt_y) = generate_host_key_pair_p256();
    let cert = p256_synth_cert(0x11, &drive_lt_x, &drive_lt_y, &la_priv);
    let (host_priv, _hx, _hy) = generate_host_key_pair_p256();

    let mut emu = DriveEmuP256::new(drive_lt_priv, cert);
    emu.bad_step6_sig = true;
    let err =
        aacs2_authenticate_p256_with_anchor(&mut emu, &host_priv, &[0x11u8; 132], &la_x, &la_y)
            .expect_err("a corrupted step-6 signature must abort the AKE");
    assert!(
        matches!(err, Error::AacsKeyVerify),
        "rejection must fire at the step-6 signature check; got {err:?}"
    );
}

// ── run_cert_handshake full success ── auth, VID read,
// AND read-data-keys all succeed here; every other test above stops
// short — this is the only one reaching the final `Ok(CertHandshake)`.
#[test]
fn run_cert_handshake_succeeds_end_to_end() {
    let mut t = DriveEmu::new();
    t.serve_data_keys = true;
    let ch =
        run_handshake_v1(&mut t, &[dummy_cert()]).expect("auth + VID + data-key reads all succeed");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert!(
        ch.read_data_key.is_some(),
        "a served data-key block must decrypt"
    );
    assert!(ch.read_data_key_err.is_none());

    // Fix 4: the AGID must be released on the fully-SUCCESSFUL path too (it
    // used to leak, slowly draining the drive's 4-AGID pool across discs).
    // The last CDB is a REPORT KEY (0xA4) with format 0x3F in byte 10.
    let last = t.cdbs.last().expect("commands were issued");
    assert_eq!(last[0], crate::login::scsi::SCSI_REPORT_KEY);
    assert_eq!(
        last[10] & 0x3F,
        0x3F,
        "AGID must be released after the final data-key read"
    );
}

// A backward-compat 2.0 drive that also speaks 1.0: it completes the 1.0 AKE
// but its bus key fails the VID MAC, then serves a native P-256 AKE (phase
// keyed off payload length). Proves fix 2: 1.0 MAC failure falls to P-256.
struct HybridDrive {
    // AACS 1.0 material.
    la1_x: [u8; 20],
    la1_y: [u8; 20],
    lt1_priv: [u8; 20],
    cert1: Vec<u8>,
    eph1_priv: [u8; 20],
    eph1_x: [u8; 20],
    eph1_y: [u8; 20],
    host_nonce1: [u8; 20],
    bus1: Option<[u8; 16]>,
    // AACS 2.0 (P-256) material.
    la2_x: [u8; 32],
    la2_y: [u8; 32],
    lt2_priv: [u8; 32],
    cert2: Vec<u8>,
    eph2_priv: [u8; 32],
    eph2_x: [u8; 32],
    eph2_y: [u8; 32],
    host_nonce2: [u8; 20],
    bus2: Option<[u8; 16]>,
    drive_nonce: [u8; 20],
    vid: [u8; 16],
    /// Set once the host begins the native P-256 AKE (a 156-byte host cert
    /// send arrives) — the assertion that the fallback was actually reached.
    reached_p256: bool,
    /// AACS 1.0 (116-byte) host-cert sends seen at SEND KEY format 0x01.
    v1_cert_sends: usize,
}

impl HybridDrive {
    fn new() -> Self {
        let (la1_priv, la1_x, la1_y) = generate_host_key_pair();
        let (lt1_priv, lt1_x, lt1_y) = generate_host_key_pair();
        let (eph1_priv, eph1_x, eph1_y) = generate_host_key_pair();
        let cert1 = v1_synth_cert(0x01, 0x00, &lt1_x, &lt1_y, &la1_priv);

        let (la2_priv, la2_x, la2_y) = generate_host_key_pair_p256();
        let (lt2_priv, lt2_x, lt2_y) = generate_host_key_pair_p256();
        let (eph2_priv, eph2_x, eph2_y) = generate_host_key_pair_p256();
        let cert2 = p256_synth_cert(0x11, &lt2_x, &lt2_y, &la2_priv);

        let mut drive_nonce = [0u8; 20];
        use rand::Rng;
        rand::rng().fill_bytes(&mut drive_nonce);
        HybridDrive {
            la1_x,
            la1_y,
            lt1_priv,
            cert1,
            eph1_priv,
            eph1_x,
            eph1_y,
            host_nonce1: [0u8; 20],
            bus1: None,
            la2_x,
            la2_y,
            lt2_priv,
            cert2,
            eph2_priv,
            eph2_x,
            eph2_y,
            host_nonce2: [0u8; 20],
            bus2: None,
            drive_nonce,
            vid: [0x5Au8; 16],
            reached_p256: false,
            v1_cert_sends: 0,
        }
    }
}

impl ScsiTransport for HybridDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> crate::login::scsi::Result<crate::login::scsi::ScsiResult> {
        let ok = |payload: Vec<u8>, data: &mut [u8]| {
            let n = payload.len().min(data.len());
            data[..n].copy_from_slice(&payload[..n]);
            Ok(crate::login::scsi::ScsiResult {
                status: 0,
                bytes_transferred: n,
                sense: [0u8; 32],
            })
        };
        let len = ((cdb[8] as usize) << 8) | cdb[9] as usize;
        match cdb[0] {
            crate::login::scsi::SCSI_REPORT_KEY => match cdb[10] & 0x3F {
                0x3F => ok(vec![0u8; 2], data),
                0x00 => ok(vec![0u8; 8], data),
                0x01 if len >= 156 => {
                    // v2 drive cert (156): 4 hdr + 20 nonce + 132 cert.
                    let mut r = vec![0u8; 156];
                    r[4..24].copy_from_slice(&self.drive_nonce);
                    r[24..156].copy_from_slice(&self.cert2);
                    ok(r, data)
                }
                0x01 => {
                    // v1 drive cert (116).
                    let mut r = vec![0u8; 116];
                    r[4..24].copy_from_slice(&self.drive_nonce);
                    r[24..116].copy_from_slice(&self.cert1);
                    ok(r, data)
                }
                0x02 if len >= 132 => {
                    // v2 drive key point + P-256 signature by lt2.
                    let mut signed = Vec::with_capacity(84);
                    signed.extend_from_slice(&self.host_nonce2);
                    signed.extend_from_slice(&self.eph2_x);
                    signed.extend_from_slice(&self.eph2_y);
                    let (sr, ss) = ecdsa_sign_p256(&self.lt2_priv, &signed);
                    let mut r = vec![0u8; 132];
                    r[4..36].copy_from_slice(&self.eph2_x);
                    r[36..68].copy_from_slice(&self.eph2_y);
                    r[68..100].copy_from_slice(&sr);
                    r[100..132].copy_from_slice(&ss);
                    ok(r, data)
                }
                0x02 => {
                    // v1 drive key point + signature by lt1.
                    let mut signed = [0u8; 60];
                    signed[..20].copy_from_slice(&self.host_nonce1);
                    signed[20..40].copy_from_slice(&self.eph1_x);
                    signed[40..60].copy_from_slice(&self.eph1_y);
                    let (sr, ss) = ecdsa_sign(&self.lt1_priv, &signed);
                    let mut r = vec![0u8; 84];
                    r[4..24].copy_from_slice(&self.eph1_x);
                    r[24..44].copy_from_slice(&self.eph1_y);
                    r[44..64].copy_from_slice(&sr);
                    r[64..84].copy_from_slice(&ss);
                    ok(r, data)
                }
                _ => ok(vec![0u8; 2], data),
            },
            crate::login::scsi::SCSI_SEND_KEY => {
                match cdb[10] & 0x3F {
                    0x01 if len >= 156 => {
                        self.reached_p256 = true;
                        self.host_nonce2.copy_from_slice(&data[4..24]);
                    }
                    0x01 => {
                        self.v1_cert_sends += 1;
                        self.host_nonce1.copy_from_slice(&data[4..24]);
                    }
                    0x02 if len >= 132 => {
                        let mut hx = [0u8; 32];
                        let mut hy = [0u8; 32];
                        hx.copy_from_slice(&data[4..36]);
                        hy.copy_from_slice(&data[36..68]);
                        self.bus2 = compute_bus_key_p256(&self.eph2_priv, &hx, &hy);
                    }
                    0x02 => {
                        let mut hx = [0u8; 20];
                        let mut hy = [0u8; 20];
                        hx.copy_from_slice(&data[4..24]);
                        hy.copy_from_slice(&data[24..44]);
                        self.bus1 = compute_bus_key(&self.eph1_priv, &hx, &hy);
                    }
                    _ => {}
                }
                ok(vec![], data)
            }
            crate::login::scsi::SCSI_READ_DISC_STRUCTURE => match cdb[7] {
                0x80 => {
                    // v2 VID authenticates (good MAC under bus2); the v1 VID
                    // does NOT (corrupted MAC under bus1) → the fallback.
                    let (bus, good) = match self.bus2 {
                        Some(b) => (b, true),
                        None => (self.bus1.expect("v1 bus key derived"), false),
                    };
                    let mut mac = aes_cmac_16(&self.vid, &bus);
                    if !good {
                        mac[0] ^= 0xFF;
                    }
                    let mut r = vec![0u8; 36];
                    r[4..20].copy_from_slice(&self.vid);
                    r[20..36].copy_from_slice(&mac);
                    ok(r, data)
                }
                _ => {
                    let mut r = vec![0u8; 36];
                    r[4..20].copy_from_slice(&[0x7Bu8; 16]);
                    r[20..36].copy_from_slice(&[0x7Cu8; 16]);
                    ok(r, data)
                }
            },
            _ => ok(vec![0u8; 2], data),
        }
    }
}

// Fix 2: a backward-compat 2.0 drive completes the AACS 1.0 AKE but its
// 1.0 VID MAC fails; with v2 creds present, the handshake must fall through
// to the native P-256 AKE (not terminate with VidUnavailable) and complete.
#[test]
fn vid_mac_failure_on_the_1_0_path_falls_through_to_p256() {
    let mut drive = HybridDrive::new();
    let (l1x, l1y) = (drive.la1_x, drive.la1_y);
    let (l2x, l2y) = (drive.la2_x, drive.la2_y);

    // Host cert: a self-consistent v1 pair PLUS v2 creds (a 0x11 host cert
    // embedding the host's own P-256 pubkey so the step-7 self-verify passes;
    // its LA signer is irrelevant — neither side checks the host cert sig).
    let v1 = dummy_cert();
    let (hv2_priv, hv2_x, hv2_y) = generate_host_key_pair_p256();
    let (throwaway_la, _, _) = generate_host_key_pair_p256();
    let host_cert = HostCert {
        private_key: v1.private_key,
        certificate: v1.certificate.clone(),
        private_key_v2: Some(hv2_priv),
        certificate_v2: Some(p256_synth_cert(0x11, &hv2_x, &hv2_y, &throwaway_la)),
    };

    let ch = run_cert_handshake_with_anchors(
        &mut drive,
        std::slice::from_ref(&host_cert),
        (&l1x, &l1y),
        (&l2x, &l2y),
        true, // P-256 enabled (the test seam; production keeps it gated)
    )
    .expect("the 1.0 VID MAC fails, so the native P-256 AKE must complete");
    assert_eq!(ch.volume_id, [0x5Au8; 16], "the P-256 VID must be returned");
    assert!(
        ch.read_data_key.is_some(),
        "the P-256 path served a bus key"
    );
    assert!(
        drive.reached_p256,
        "the native P-256 AKE must have been reached after the 1.0 VID MAC failure"
    );
}

// SLOT for a REAL AACS 2.0 host certificate (a side agent is sourcing
// one): when it lands, drop the fixture + real LA anchor here and remove
// `#[ignore]`. Until then this documents the missing fixture without failing CI.
#[test]
#[ignore = "pending a genuine AACS 2.0 host/drive certificate fixture"]
fn real_aacs2_cert_verifies_under_the_published_la_anchor() {
    // const REAL_2_0_DRIVE_CERT_HEX: &str = "…132 bytes…";
    // let cert = hex_to_bytes(REAL_2_0_DRIVE_CERT_HEX);
    // assert!(verify_cert_p256(&cert, &AACS2_LA_PUB_X, &AACS2_LA_PUB_Y));
    unimplemented!("drop a genuine 2.0 cert fixture here");
}

// ── Host-signing self-verify: the class of bug the priv·G check exposes ──
// Targets the AKE host-signing surface (step 7). Pre-existing tests
// round-trip a FRESH keypair (self-consistent), so can't catch a mispairing.

/// A helper that returns `(priv·G).x‖.y` as the AACS-1.0 20-byte pair, so
/// tests can assert the base-point plumbing (`ec_mul` over `EC_G`) against
/// an independently-extracted cert public key. Cross-checks libaacs, which
/// derives the host public key the same way (`crypto_create_host_key_pair`).
fn priv_times_g_v1(priv_key: &[u8; 20]) -> ([u8; 20], [u8; 20]) {
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);
    let d = BigUint::from_bytes_be(priv_key);
    let q = ec_mul(&d, &g, &a, &p);
    let mut x = [0u8; 20];
    let mut y = [0u8; 20];
    x.copy_from_slice(&to_bytes_be_padded(&q.x, 20));
    y.copy_from_slice(&to_bytes_be_padded(&q.y, 20));
    (x, y)
}

/// For an internally-consistent host cert (`dummy_cert`), `priv·G` MUST
/// equal the public key extracted at the AACS-1.0 offsets 12/32 — the exact
/// check that separates "cert_pub_key offset wrong / wrong base point" from
/// "signing algorithm wrong". Synthetic twin of the real-cert check in
/// `real_host_certs_priv_times_g_and_self_verify`.
#[test]
fn priv_times_g_equals_cert_pub_key_for_a_consistent_cert() {
    let hc = dummy_cert();
    let priv_key = hc.private_key;
    let (qx, qy) = priv_times_g_v1(&priv_key);
    let (cx, cy) = cert_pub_key(&hc.certificate);
    assert_eq!(qx, cx, "priv·G x must equal cert pub_x at offset 12");
    assert_eq!(qy, cy, "priv·G y must equal cert pub_y at offset 32");
}

/// The FIX-TARGET property in primitive form: a signature made with a host
/// cert's private key MUST verify against the SAME cert's public key over
/// arbitrary 60-byte step-7 data — the exact "sign with cert priv, verify
/// with cert_pub_key(cert)" path that hardware exercises.
#[test]
fn ecdsa_sign_self_verifies_against_own_cert_pubkey_60_bytes() {
    let hc = dummy_cert();
    let (cx, cy) = cert_pub_key(&hc.certificate);
    let data = [0xA5u8; 60];
    let (r, s) = ecdsa_sign(&hc.private_key, &data);
    assert!(
        ecdsa_verify(&cx, &cy, &r, &s, &data),
        "a signature by the cert's private key must self-verify against its pubkey"
    );
}

/// The REPRODUCTION (no hardware, no secrets): a signature by a private key
/// that does NOT match the certificate's public key fails to self-verify —
/// exactly the `ffff80000210` mispaired-keydb failure mode, which the step-7
/// guard turns into a precise host-side error.
#[test]
fn ecdsa_sign_fails_to_self_verify_against_a_mismatched_cert_pubkey() {
    let hc = mispaired_host_cert();
    let (cx, cy) = cert_pub_key(&hc.certificate);
    let data = [0xA5u8; 60];
    let (r, s) = ecdsa_sign(&hc.private_key, &data);
    assert!(
        !ecdsa_verify(&cx, &cy, &r, &s, &data),
        "a signature by a mismatched private key must NOT verify against the cert pubkey"
    );
    // …and priv·G must NOT equal the cert's public key, either.
    let (qx, qy) = priv_times_g_v1(&hc.private_key);
    assert!(
        qx != cx || qy != cy,
        "a mispaired cert must have priv·G != cert pubkey"
    );
}

/// The step-7 self-verify GUARD, end-to-end over the 1.0 AKE: a mispaired
/// host cert must abort with `AacsHostSignVerify` at step 7 — BEFORE the
/// doomed signature is ever sent to the drive (SEND KEY format 0x02).
#[test]
fn host_sign_guard_rejects_a_mispaired_host_cert() {
    let mut emu = DriveEmu::new();
    let (lax, lay) = (emu.la_x, emu.la_y);
    let hc = mispaired_host_cert();
    emu.host_cert_pub = Some(cert_pub_key(&hc.certificate));
    let err = aacs_authenticate_with_anchor(&mut emu, &hc.private_key, &hc.certificate, &lax, &lay)
        .expect_err("a mispaired host cert must be rejected at the self-verify guard");
    assert!(
        matches!(err, Error::AacsHostSignVerify),
        "must fail at the step-7 self-verify guard; got {err:?}"
    );
    // The guard fires BEFORE step 8: no SEND KEY format 0x02 was issued.
    assert!(
        emu.host_sig_ok.is_none(),
        "the drive never checked a signature"
    );
    assert!(
        emu.cdbs
            .iter()
            .all(|c| !(c[0] == crate::login::scsi::SCSI_SEND_KEY && c[10] & 0x3F == 0x02)),
        "the doomed signature must not have been shipped"
    );
}

// ── Cert-selection fallback: skip dead pairings, roll down to a valid one ──

/// Given `[mispaired, valid]`, the unlocker gates the mispaired cert out
/// HOST-SIDE (its priv·G != cert pubkey) with no drive round-trip, then
/// authenticates with the valid one. The mispaired cert must never have
/// been shipped at SEND KEY format 0x01.
#[test]
fn fallback_skips_locally_mispaired_cert_and_auths_with_the_next_valid_one() {
    let mut emu = DriveEmu::new();
    emu.serve_data_keys = true;
    let good = dummy_cert();
    let certs = vec![mispaired_host_cert(), good.clone()];
    let ch = run_handshake_v1(&mut emu, &certs)
        .expect("the mispaired cert is skipped locally; the valid one authenticates");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert!(ch.read_data_key.is_some());
    assert_eq!(
        emu.certs_sent.len(),
        1,
        "only the VALID cert may reach the drive; the mispaired one is gated out"
    );
    assert_eq!(&emu.certs_sent[0][..], &good.certificate[..92]);
}

/// Given `[valid_revoked_by_drive, valid_accepted]` where BOTH pass the
/// host-side keypair gate, a drive-side 6F/00 (copy-protection key-exchange
/// failure — the HRL-revocation shape) on the first cert-send must roll
/// through to the second cert, which authenticates. Both certs are shipped:
/// revocation is only discoverable via a drive round-trip.
#[test]
fn fallback_rolls_past_a_drive_revoked_cert_to_the_next_accepted_one() {
    let mut emu = DriveEmu::new();
    emu.serve_data_keys = true;
    emu.revoke_cert_sends = 1;
    let first = dummy_cert();
    let second = dummy_cert();
    assert!(aacs1_keypair_matches(
        &first.private_key,
        &first.certificate
    ));
    assert!(aacs1_keypair_matches(
        &second.private_key,
        &second.certificate
    ));
    let ch = run_handshake_v1(&mut emu, &[first.clone(), second.clone()])
        .expect("roll past the revoked cert and authenticate with the next");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert_eq!(
        emu.certs_sent.len(),
        2,
        "the revoked cert IS shipped (a round-trip reveals revocation), then the next"
    );
    assert_eq!(&emu.certs_sent[0][..], &first.certificate[..92]);
    assert_eq!(&emu.certs_sent[1][..], &second.certificate[..92]);
}

/// A LONE mispaired cert must fail cleanly WITHOUT any drive round-trip —
/// the host-side gate fires before a single CDB is issued. Because no cert
/// ever reached the drive, the outcome is `NoUsableHostCert` (a keydb/
/// host-cert problem), not the `HandshakeRejected` a drive would have to
/// issue. Uses the mock transport so a wasted SEND KEY 0x01 would be caught.
#[test]
fn only_a_mispaired_cert_fails_without_any_drive_round_trip() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let err = run_cert_handshake(&mut t, &[mispaired_host_cert()])
        .expect_err("a lone mispaired cert cannot authenticate");
    assert!(matches!(err, CertRouteFailure::NoUsableHostCert));
    assert_eq!(
        t.calls(),
        0,
        "no SCSI command may be issued for a locally-dead pairing"
    );
    assert!(
        t.cdbs
            .iter()
            .all(|c| c[0] != crate::login::scsi::SCSI_SEND_KEY),
        "no SEND KEY cert-send round-trip for a locally-dead cert"
    );
}

/// The single-valid-cert happy path is unchanged: exactly one cert is
/// shipped to the drive and the handshake succeeds (the up-front gate must
/// not skip a genuinely-valid cert).
#[test]
fn single_valid_cert_still_ships_exactly_one_cert_and_succeeds() {
    let mut emu = DriveEmu::new();
    emu.serve_data_keys = true;
    let good = dummy_cert();
    let ch = run_handshake_v1(&mut emu, std::slice::from_ref(&good))
        .expect("a lone valid cert authenticates as before");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert_eq!(emu.certs_sent.len(), 1);
    assert_eq!(&emu.certs_sent[0][..], &good.certificate[..92]);
}

/// A dead-v1 pairing that ALSO carries v2 creds must be skipped up front in
/// production (`allow_p256 = false`) exactly like a plain dead pairing — the
/// up-front `has_v2` gate must honor `allow_p256` the way `attempt_one_cert`
/// does. Otherwise each such cert reaches the drive, fails the step-7
/// self-verify, and burns a `MAX_CERT_ATTEMPTS` slot: `[dead+v2 ×3, valid]`
/// exhausts the cap and the valid cert is never tried. With the gate fixed,
/// none of the three dead certs ships a byte and the valid one authenticates.
#[test]
fn dead_v1_with_v2_creds_is_skipped_up_front_when_p256_disabled() {
    let mut emu = DriveEmu::new();
    emu.serve_data_keys = true;
    // A dead v1 pairing whose cert also advertises v2 creds. Under
    // `allow_p256 = false` the v2 path can never run, so this cert offers the
    // drive nothing and must be gated out host-side.
    let dead_with_v2 = || {
        let mut hc = mispaired_host_cert();
        hc.private_key_v2 = Some([0x11u8; 32]);
        hc.certificate_v2 = Some(vec![0x11u8; 92]);
        hc
    };
    let good = dummy_cert();
    let certs = vec![dead_with_v2(), dead_with_v2(), dead_with_v2(), good.clone()];
    let ch = run_handshake_v1(&mut emu, &certs)
        .expect("the dead+v2 certs are skipped up front; the valid one authenticates");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert!(ch.read_data_key.is_some());
    assert_eq!(
        emu.certs_sent.len(),
        1,
        "only the VALID cert may reach the drive; the dead+v2 certs are gated \
             out up front and must not consume the MAX_CERT_ATTEMPTS cap"
    );
    assert_eq!(&emu.certs_sent[0][..], &good.certificate[..92]);
}

/// The positive counterpart, end-to-end: a consistent host cert passes the
/// step-7 guard AND the drive, verifying the host signature the way real
/// hardware does, confirms it against the EXACT step-7 layout
/// (`drive_nonce || host_key_point_x || host_key_point_y`). Pins the
/// production signed-data layout to libaacs's `crypto_aacs_sign` block.
#[test]
fn host_sign_guard_accepts_consistent_cert_and_drive_verifies_step7_layout() {
    let hc = dummy_cert();
    let (cx, cy) = cert_pub_key(&hc.certificate);
    let mut emu = DriveEmu::new();
    emu.host_cert_pub = Some((cx, cy));
    let (lax, lay) = (emu.la_x, emu.la_y);
    let auth =
        aacs_authenticate_with_anchor(&mut emu, &hc.private_key, &hc.certificate, &lax, &lay)
            .expect("a consistent host cert must complete the AKE through step 9");
    assert_ne!(auth.bus_key, [0u8; 16], "a bus key must be derived");
    assert_eq!(
        emu.host_sig_ok,
        Some(true),
        "the drive must verify the host signature over drive_nonce||host_x||host_y"
    );
}

/// Step-6 (DRIVE signature) verify, 1.0 primitive: the host verifies
/// `sign(host_nonce || drive_key_point)` against the drive cert's public
/// key. A valid signature verifies; tampering the data OR the signature
/// rejects — the exact acceptance/rejection the step-6 check performs.
#[test]
fn step6_drive_key_signature_valid_and_invalid() {
    // Drive long-term keypair (stands in for the drive cert key).
    let (drive_priv, drive_x, drive_y) = generate_host_key_pair();
    // Ephemeral drive key point that gets signed.
    let (_eph_priv, kx, ky) = generate_host_key_pair();
    let host_nonce = [0x33u8; 20];

    let mut signed = [0u8; 60];
    signed[..20].copy_from_slice(&host_nonce);
    signed[20..40].copy_from_slice(&kx);
    signed[40..60].copy_from_slice(&ky);
    let (r, s) = ecdsa_sign(&drive_priv, &signed);

    assert!(
        ecdsa_verify(&drive_x, &drive_y, &r, &s, &signed),
        "a genuine drive key-point signature must verify"
    );
    // Tampered signed data → reject.
    let mut bad = signed;
    bad[59] ^= 0x01;
    assert!(
        !ecdsa_verify(&drive_x, &drive_y, &r, &s, &bad),
        "a tampered signed region must be rejected"
    );
    // Tampered signature → reject.
    let mut bad_s = s;
    bad_s[19] ^= 0x01;
    assert!(
        !ecdsa_verify(&drive_x, &drive_y, &r, &bad_s, &signed),
        "a tampered signature must be rejected"
    );
    // Wrong public key → reject.
    let (_p2, wx, wy) = generate_host_key_pair();
    assert!(
        !ecdsa_verify(&wx, &wy, &r, &s, &signed),
        "the wrong public key must be rejected"
    );
}

/// `read_volume_id` ACCEPTS a correct MAC and returns the VID; and REJECTS
/// a wrong MAC with `AacsVidMac`. Exercises the function through the
/// transport (existing MAC tests are primitive-level or via run_cert_handshake).
#[test]
fn read_volume_id_accepts_correct_mac_and_rejects_wrong_mac() {
    let bus_key = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32,
        0x10,
    ];
    let vid = [
        0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
        0x88,
    ];
    let mac = aes_cmac_16(&vid, &bus_key);

    // Accept path.
    let mut good = vec![0u8; 36];
    good[4..20].copy_from_slice(&vid);
    good[20..36].copy_from_slice(&mac);
    let mut t = MockTransport::always(Reply::good(good));
    let mut auth = AacsAuth {
        bus_key,
        agid: 0,
        volume_id: None,
        read_data_key: None,
        bus_encryption_capable: true,
    };
    let got = read_volume_id(&mut t, &mut auth).expect("a correct MAC must be accepted");
    assert_eq!(got, vid, "the VID must be returned verbatim");
    assert_eq!(auth.volume_id, Some(vid), "the VID must be recorded");

    // Reject path: a wrong MAC.
    let mut bad = vec![0u8; 36];
    bad[4..20].copy_from_slice(&vid);
    bad[20..36].copy_from_slice(&mac);
    bad[20] ^= 0x01; // corrupt one MAC byte
    let mut t2 = MockTransport::always(Reply::good(bad));
    let mut auth2 = AacsAuth {
        bus_key,
        agid: 0,
        volume_id: None,
        read_data_key: None,
        bus_encryption_capable: true,
    };
    let e = read_volume_id(&mut t2, &mut auth2).expect_err("a wrong MAC must be rejected");
    assert!(matches!(e, Error::AacsVidMac), "got {e:?}");
    assert!(
        auth2.volume_id.is_none(),
        "no VID may be recorded on MAC failure"
    );
}

// ── Real-keydb-driven suite (the priv·G check that root-caused the bug) ──

/// Load the real host certs from the keydb JSON at `$FREEMKV_KEYDB_JSON`.
/// Private keys must NEVER be committed here, so the tests using this are
/// `#[ignore]`d and panic on any load failure rather than silently passing.
fn load_keydb_host_certs() -> Vec<(Vec<u8>, [u8; 20])> {
    let path =
        std::env::var("FREEMKV_KEYDB_JSON").expect("set FREEMKV_KEYDB_JSON to a keydb JSON export");
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    let json: serde_json::Value =
        serde_json::from_str(&raw).unwrap_or_else(|e| panic!("parse {path}: {e}"));
    let arr = json
        .get("host_certs")
        .and_then(|v| v.as_array())
        .unwrap_or_else(|| panic!("{path}: no host_certs array"));
    let hexb = |s: &str| -> Vec<u8> {
        assert!(s.len().is_multiple_of(2), "odd-length hex");
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
            .collect()
    };
    let field = |c: &serde_json::Value, i: usize, k: &str| -> Vec<u8> {
        hexb(
            c.get(k)
                .and_then(|v| v.as_str())
                .unwrap_or_else(|| panic!("host_certs[{i}]: missing {k}")),
        )
    };
    let mut out = Vec::new();
    for (i, c) in arr.iter().enumerate() {
        let hc = field(c, i, "hc");
        let pk = field(c, i, "pk");
        if hc.len() == 92 && pk.len() == 20 {
            let mut priv_key = [0u8; 20];
            priv_key.copy_from_slice(&pk);
            out.push((hc, priv_key));
        }
    }
    out
}

/// For EVERY real host cert: it is a genuine LA-signed cert, and — for the
/// internally-consistent ones — `priv·G == cert_pub_key(cert)` AND a
/// signature by its private key self-verifies against its cert pubkey. Any
/// mispaired entry (priv·G != pubkey) is REPORTED, not silently tolerated.
#[test]
#[ignore = "needs a local keydb JSON via FREEMKV_KEYDB_JSON"]
fn real_host_certs_priv_times_g_and_self_verify() {
    let certs = load_keydb_host_certs();
    assert!(!certs.is_empty(), "keydb must carry at least one host cert");

    let mut consistent = 0usize;
    let mut mispaired: Vec<String> = Vec::new();
    for (i, (hc, priv_key)) in certs.iter().enumerate() {
        // Every entry's certificate must carry a genuine LA signature.
        assert!(verify_cert(hc), "cert {i}: LA signature must verify");

        let (cx, cy) = cert_pub_key(hc);
        let (qx, qy) = priv_times_g_v1(priv_key);
        if qx == cx && qy == cy {
            consistent += 1;
            // The fix-target property: sign→self-verify MUST pass.
            let data = [0x5Au8; 60];
            let (r, s) = ecdsa_sign(priv_key, &data);
            assert!(
                ecdsa_verify(&cx, &cy, &r, &s, &data),
                "cert {i}: a consistent keydb pair must sign→self-verify"
            );
        } else {
            let hostid: String = hc[4..10].iter().map(|b| format!("{b:02x}")).collect();
            mispaired.push(hostid);
        }
    }
    assert!(
        consistent >= 1,
        "at least one internally-consistent real cert must exist"
    );
    if !mispaired.is_empty() {
        eprintln!(
            "note: {} keydb ent/ies are MISPAIRED (priv·G != cert pubkey): {mispaired:?} — \
                 the step-7 self-verify guard correctly rejects these host-side",
            mispaired.len()
        );
    }
}

/// The precise root-cause reproduction, keydb-driven: the `ffff80000210`
/// entry pairs a valid, LA-signed certificate with the WRONG private key —
/// a byte-for-byte duplicate of the `ffff000000ae` entry's key — so
/// `priv·G` yields the OTHER entry's public key and the step-7 self-verify
/// guard (correctly) rejects it. Documents that the bug is a corrupt keydb
/// entry, not a defect in `ecdsa_sign` / `cert_pub_key`.
#[test]
#[ignore = "needs a local keydb JSON via FREEMKV_KEYDB_JSON"]
fn keydb_entry_ffff80000210_is_mispaired_with_a_duplicate_private_key() {
    let certs = load_keydb_host_certs();
    let find = |hostid_hex: &str| -> Option<(Vec<u8>, [u8; 20])> {
        certs.iter().find_map(|(hc, pk)| {
            let hid: String = hc[4..10].iter().map(|b| format!("{b:02x}")).collect();
            (hid == hostid_hex).then(|| (hc.clone(), *pk))
        })
    };
    let (Some((cert210, pk210)), Some((_certae, pkae))) =
        (find("ffff80000210"), find("ffff000000ae"))
    else {
        panic!("keydb lacks host ids ffff80000210 / ffff000000ae");
    };

    // Its certificate is genuine (LA-signed) — the cert is NOT the problem.
    assert!(
        verify_cert(&cert210),
        "the ffff80000210 cert is genuinely LA-signed"
    );

    // The stored private key is a byte-for-byte duplicate of another entry.
    assert_eq!(
        pk210, pkae,
        "the ffff80000210 private key is a duplicate of the ffff000000ae key"
    );

    // Consequently priv·G != this cert's public key: the mispairing.
    let (cx, cy) = cert_pub_key(&cert210);
    let (qx, qy) = priv_times_g_v1(&pk210);
    assert!(
        qx != cx || qy != cy,
        "priv·G must NOT equal the ffff80000210 cert public key (mispaired)"
    );

    // And a signature by the stored key fails to self-verify — precisely
    // what the drive rejects as KEY NOT ESTABLISHED and what the guard now
    // catches host-side.
    let data = [0x5Au8; 60];
    let (r, s) = ecdsa_sign(&pk210, &data);
    assert!(
        !ecdsa_verify(&cx, &cy, &r, &s, &data),
        "the mispaired key must fail to self-verify against its cert pubkey"
    );
}

// ── Cert-loop classification regressions ──

/// `v1` plus usable v2 creds: a 0x11 host cert embedding the host's own
/// P-256 key, so the P-256 step-7 self-verify passes.
fn with_v2_creds(v1: HostCert) -> HostCert {
    let (hv2_priv, hv2_x, hv2_y) = generate_host_key_pair_p256();
    let (throwaway_la, _, _) = generate_host_key_pair_p256();
    let mut hc = v1;
    hc.private_key_v2 = Some(hv2_priv);
    hc.certificate_v2 = Some(p256_synth_cert(0x11, &hv2_x, &hv2_y, &throwaway_la));
    hc
}

/// A drive-side ILLEGAL REQUEST (the HRL-revocation 05/6F shape) is a
/// per-cert rejection: the loop moves to the next cert, but only up to the
/// wedge-guard cap of 3 drive attempts, with the backoff between them.
#[test]
fn illegal_request_rejections_roll_to_the_next_cert_within_the_cap() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let certs = vec![dummy_cert(), dummy_cert(), dummy_cert(), dummy_cert()];
    let started = std::time::Instant::now();
    let err = run_cert_handshake(&mut t, &certs).expect_err("every cert rejected");
    assert_eq!(err, CertRouteFailure::HostCertRejected);
    // 5 CDBs per attempt (4 invalidates + the refused AGID alloc), 3 attempts.
    assert_eq!(
        t.calls(),
        15,
        "exactly MAX_CERT_ATTEMPTS certs reach the drive"
    );
    assert!(started.elapsed() >= std::time::Duration::from_millis(1900));
}

/// A drive cert that fails LA verification is the DRIVE's problem: no
/// other host cert can fix it, so the loop must stop after one attempt.
#[test]
fn drive_cert_verify_failure_ends_the_loop_after_one_attempt() {
    let mut emu = DriveEmu::new();
    let (wrong_x, wrong_y) = {
        let (_p, x, y) = generate_host_key_pair();
        (x, y)
    };
    let certs = vec![dummy_cert(), dummy_cert(), dummy_cert()];
    let err = run_cert_handshake_with_anchors(
        &mut emu,
        &certs,
        (&wrong_x, &wrong_y),
        (&[0u8; 32], &[0u8; 32]),
        false,
    )
    .expect_err("the drive cert never verifies");
    assert_eq!(err, CertRouteFailure::HostCertRejected);
    assert_eq!(
        emu.certs_sent.len(),
        1,
        "no further host cert may be shipped"
    );
}

/// A bad step-6 drive key-point signature may be leftover session state,
/// not proven host-cert independent: a per-cert reject, drive not marked dead.
#[test]
fn drive_key_signature_failure_is_a_per_cert_reject() {
    let mut emu = DriveEmu::new();
    emu.bad_step6_sig = true;
    let (lax, lay) = (emu.la_x, emu.la_y);
    let la = (&lax, &lay, &[0u8; 32], &[0u8; 32]);
    match attempt_one_cert(&mut emu, &dummy_cert(), 0, la, true, false) {
        CertOutcome::Reject {
            error,
            v1_drive_dead,
        } => {
            assert!(matches!(error, Error::AacsKeyVerify), "got {error:?}");
            assert!(
                !v1_drive_dead,
                "a step-6 failure must not mark the drive dead"
            );
        }
        _ => panic!("expected a per-cert Reject"),
    }
}

/// A type-0x11 drive cert on the 1.0 path is a genuine 2.0 drive: carried
/// forward as drive-dead; a zeroed (type 0x00) cert is not.
#[test]
fn only_a_recognised_drive_cert_type_marks_the_1_0_drive_dead() {
    for (cert_type, dead) in [(0x11u8, true), (0x00u8, false)] {
        let mut cert_resp = vec![0u8; 116];
        cert_resp[24] = cert_type;
        let mut script = vec![Reply::good(vec![0u8; 2]); 4];
        script.push(Reply::good(vec![0u8; 8]));
        script.push(Reply::good(vec![]));
        script.push(Reply::good(cert_resp));
        let mut t = MockTransport::scripted(script, Reply::good(vec![0u8; 2]));
        let la = (&AACS_LA_PUB_X, &AACS_LA_PUB_Y, &[0u8; 32], &[0u8; 32]);
        match attempt_one_cert(&mut t, &dummy_cert(), 0, la, true, false) {
            CertOutcome::Reject {
                error,
                v1_drive_dead,
            } => {
                assert!(matches!(error, Error::AacsCertVerify), "got {error:?}");
                assert_eq!(v1_drive_dead, dead, "cert type {cert_type:#04x}");
            }
            _ => panic!("expected a per-cert Reject"),
        }
    }
}

/// A zeroed (type 0x00) drive cert served GOOD-status for a revoked host
/// cert is not proven drive-side: the loop must still try, and accept, the
/// next host cert.
#[test]
fn zeroed_drive_cert_for_one_host_cert_still_tries_the_next() {
    let mut emu = DriveEmu::new();
    emu.serve_data_keys = true;
    emu.zero_drive_cert_reads = 1;
    let first = dummy_cert();
    let second = dummy_cert();
    // dummy_cert draws a fresh random keypair, so the two certs differ.
    assert_ne!(first.certificate, second.certificate);
    let ch = run_handshake_v1(&mut emu, &[first, second.clone()])
        .expect("the second cert authenticates");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert_eq!(emu.certs_sent.len(), 2);
    assert_eq!(&emu.certs_sent[1][..], &second.certificate[..92]);
}

/// Once the drive's 1.0 side is proven dead, a later cert with v2 creds
/// still gets its native P-256 attempt, without re-running the 1.0 AKE.
#[test]
fn dead_1_0_drive_side_still_lets_a_later_v2_cert_try_p256() {
    let mut drive = HybridDrive::new();
    let (l2x, l2y) = (drive.la2_x, drive.la2_y);
    let (_p, wrong_x, wrong_y) = generate_host_key_pair();
    let certs = vec![dummy_cert(), with_v2_creds(dummy_cert())];
    let ch = run_cert_handshake_with_anchors(
        &mut drive,
        &certs,
        (&wrong_x, &wrong_y),
        (&l2x, &l2y),
        true,
    )
    .expect("the v2 cert completes the native P-256 AKE");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert!(drive.reached_p256);
    assert_eq!(
        drive.v1_cert_sends, 1,
        "the dead 1.0 AKE must not be re-run"
    );
}

/// A cert whose v1 pairing is known dead up front but which carries v2
/// creds goes straight to the P-256 AKE: its v1 cert never reaches the drive.
#[test]
fn dead_v1_pairing_with_v2_creds_skips_the_1_0_ake() {
    let mut drive = HybridDrive::new();
    let (l1x, l1y) = (drive.la1_x, drive.la1_y);
    let (l2x, l2y) = (drive.la2_x, drive.la2_y);
    let hc = with_v2_creds(mispaired_host_cert());
    let ch = run_cert_handshake_with_anchors(
        &mut drive,
        std::slice::from_ref(&hc),
        (&l1x, &l1y),
        (&l2x, &l2y),
        true,
    )
    .expect("the P-256 AKE completes");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert_eq!(
        drive.v1_cert_sends, 0,
        "a known-dead v1 pairing is not shipped"
    );
}

/// With P-256 enabled, a v2 cert shorter than 132 bytes (131 here) is not
/// usable v2 creds: with a dead v1 pairing it is skipped up front, burns no
/// wedge-guard attempt, and a later valid 132-byte cert is still tried.
#[test]
fn short_v2_cert_is_skipped_up_front_under_p256() {
    let short_v2 = || {
        let mut hc = with_v2_creds(mispaired_host_cert());
        hc.certificate_v2.as_mut().expect("v2 cert").truncate(131);
        hc
    };
    let mut drive = HybridDrive::new();
    let (l1x, l1y) = (drive.la1_x, drive.la1_y);
    let (l2x, l2y) = (drive.la2_x, drive.la2_y);
    let mut certs = vec![short_v2(), short_v2(), short_v2()];
    certs.push(with_v2_creds(mispaired_host_cert()));
    assert_eq!(certs[3].certificate_v2.as_ref().map(Vec::len), Some(132));
    let ch = run_cert_handshake_with_anchors(&mut drive, &certs, (&l1x, &l1y), (&l2x, &l2y), true)
        .expect("the 132-byte 4th cert is tried and completes P-256");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);

    let mut t = MockTransport::always(Reply::illegal_request());
    let err =
        run_cert_handshake_with_anchors(&mut t, &[short_v2()], (&l1x, &l1y), (&l2x, &l2y), true)
            .expect_err("a short v2 cert cannot authenticate");
    assert_eq!(err, CertRouteFailure::NoUsableHostCert);
    assert_eq!(t.calls(), 0);
}

/// A non-Bus-Encryption-Capable drive (drive cert byte 1 bit 0 clear) is
/// never asked for the read data key: `read_data_key` is None and, since
/// nothing failed, `read_data_key_err` is None too (libaacs parity).
#[test]
fn non_bec_drive_is_not_asked_for_the_read_data_key() {
    let mut emu = DriveEmu::with_bec(false);
    emu.serve_data_keys = true;
    let ch = run_handshake_v1(&mut emu, &[dummy_cert()]).expect("auth + VID succeed");
    assert_eq!(ch.volume_id, [0x5Au8; 16]);
    assert!(
        ch.read_data_key.is_none(),
        "no bus key from a non-BEC drive"
    );
    assert!(
        ch.read_data_key_err.is_none(),
        "not a failure: nothing was requested"
    );
    assert!(
        emu.cdbs
            .iter()
            .all(|c| !(c[0] == crate::login::scsi::SCSI_READ_DISC_STRUCTURE && c[7] == 0x84)),
        "format 0x84 must not be issued to a non-BEC drive"
    );
}

/// A stored scalar `d + n` (still 20 bytes) is the same key as `d`: the
/// signer reduces mod n, so the pairing check must accept it too.
#[test]
fn keypair_matches_accepts_an_unreduced_private_scalar() {
    let n = BigUint::from_bytes_be(&EC_N);
    let d = BigUint::from(0x1234_5678u32);
    let mut priv_d = [0u8; 20];
    priv_d.copy_from_slice(&to_bytes_be_padded(&d, 20));
    let (qx, qy) = priv_times_g_v1(&priv_d);
    let mut cert = vec![0u8; 92];
    cert[0] = 0x02;
    cert[12..32].copy_from_slice(&qx);
    cert[32..52].copy_from_slice(&qy);

    let big = &d + &n;
    assert!(big.bits() <= 160);
    let mut priv_big = [0u8; 20];
    priv_big.copy_from_slice(&to_bytes_be_padded(&big, 20));
    let data = [0xA5u8; 60];
    let (r, s) = ecdsa_sign(&priv_big, &data);
    assert!(
        ecdsa_verify(&qx, &qy, &r, &s, &data),
        "the signer uses d mod n"
    );
    assert!(aacs1_keypair_matches(&priv_big, &cert));

    // d == n reduces to 0: never a key.
    let mut priv_n = [0u8; 20];
    priv_n.copy_from_slice(&EC_N);
    assert!(!aacs1_keypair_matches(&priv_n, &cert));
}

/// A truncated (60-byte) v1 cert whose key pair matches still fails the
/// host-side length check, so it must be skipped up front: no drive
/// round-trip, and a lone one reports NoUsableHostCert.
#[test]
fn truncated_v1_cert_is_skipped_up_front() {
    let mut short = dummy_cert();
    short.certificate.truncate(60);
    assert!(aacs1_keypair_matches(
        &short.private_key,
        &short.certificate
    ));
    let mut t = MockTransport::always(Reply::illegal_request());
    let err = run_cert_handshake(&mut t, std::slice::from_ref(&short))
        .expect_err("a truncated cert cannot authenticate");
    assert_eq!(err, CertRouteFailure::NoUsableHostCert);
    assert_eq!(t.calls(), 0);
}

/// The P-256 step-7 self-verify guard: a host cert whose embedded P-256
/// key is not the private key's aborts with `AacsHostSignVerify` BEFORE
/// step 8, so the drive never receives a host key point.
#[test]
fn p256_host_sign_guard_rejects_a_mispaired_host_cert() {
    let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
    let (drive_lt_priv, drive_lt_x, drive_lt_y) = generate_host_key_pair_p256();
    let cert = p256_synth_cert(0x11, &drive_lt_x, &drive_lt_y, &la_priv);
    let (host_priv, _hx, _hy) = generate_host_key_pair_p256();
    let (_other, ox, oy) = generate_host_key_pair_p256();
    let host_cert = p256_synth_cert(0x11, &ox, &oy, &la_priv);
    let mut emu = DriveEmuP256::new(drive_lt_priv, cert);
    let err = aacs2_authenticate_p256_with_anchor(&mut emu, &host_priv, &host_cert, &la_x, &la_y)
        .expect_err("a mispaired P-256 host cert must be rejected host-side");
    assert!(matches!(err, Error::AacsHostSignVerify), "got {err:?}");
    assert!(
        emu.bus_key.is_none(),
        "SEND KEY format 0x02 must not have been sent"
    );
}

// ── Stop (stop-design-v5 §2.3, ST-U1): AGID guard + halt-aware backoff ──

use crate::login::scsi::mock::{Ev, StopFake, agid_ledger, is_agid_release};

/// (case, setup, cancel after this CDB, expected outcome).
type AkeCase<S> = (&'static str, S, Option<fn(&[u8]) -> bool>, &'static str);

fn outcome_name(o: &CertOutcome) -> &'static str {
    match o {
        CertOutcome::Ok(_) => "Ok",
        CertOutcome::Transport => "Transport",
        CertOutcome::VidUnavailable => "VidUnavailable",
        CertOutcome::Reject { .. } => "Reject",
    }
}

fn send_key_fmt(fmt: u8) -> fn(&[u8]) -> bool {
    match fmt {
        0x01 => |c| c[0] == crate::login::scsi::SCSI_SEND_KEY && c[10] & 0x3F == 0x01,
        _ => |c| c[0] == crate::login::scsi::SCSI_SEND_KEY && c[10] & 0x3F == 0x02,
    }
}

fn is_vid_read(c: &[u8]) -> bool {
    c[0] == crate::login::scsi::SCSI_READ_DISC_STRUCTURE && c[7] == 0x80
}

/// Asserts `logins` allocations, each released exactly once through `execute_cleanup`.
fn assert_released_once(case: &str, log: &[Ev], logins: usize) {
    let (allocs, held) = agid_ledger(log);
    assert_eq!(allocs, logins, "{case}: allocations");
    assert!(!held, "{case}: the AGID is released on the way out");
    let rel = log
        .iter()
        .filter(|e| matches!(e, Ev::Cleanup(c) if is_agid_release(c)));
    assert_eq!(
        rel.count(),
        logins,
        "{case}: one release each, via execute_cleanup"
    );
}

// UT2 (stop-design-v5 §5.2) per evidence SS-7: "exactly one 0x3F per
// allocation, through `execute_cleanup`" for an error at each AACS 1.0 AKE
// step, each post-auth read, a Stop mid-AKE / mid-finish, and success.
#[test]
fn agid_released_exactly_once_on_every_ake_error_v1() {
    type Setup = fn(&mut DriveEmu);
    let cases: [AkeCase<Setup>; 9] = [
        (
            "step4 cert rejected",
            |e| e.revoke_cert_sends = 1,
            None,
            "Reject",
        ),
        (
            "step5 zero drive cert",
            |e| e.zero_drive_cert_reads = 1,
            None,
            "Reject",
        ),
        (
            "step6 bad signature",
            |e| e.bad_step6_sig = true,
            None,
            "Reject",
        ),
        (
            "stop mid-AKE",
            |_| {},
            Some(send_key_fmt(0x01)),
            "Transport",
        ),
        (
            "VID dead bus",
            |e| e.fault_on_vid_read = true,
            None,
            "Transport",
        ),
        ("VID MAC", |e| e.bad_vid_mac = true, None, "VidUnavailable"),
        ("data-key dead bus", |_| {}, None, "Transport"),
        (
            "stop after VID",
            |e| e.serve_data_keys = true,
            Some(is_vid_read),
            "Transport",
        ),
        ("success", |e| e.serve_data_keys = true, None, "Ok"),
    ];
    let hc = dummy_cert();
    for (case, setup, cancel_after, want) in cases {
        let mut emu = DriveEmu::new();
        setup(&mut emu);
        let (lx, ly) = (emu.la_x, emu.la_y);
        let mut t = StopFake::new(emu);
        t.cancel_after = cancel_after;
        let o = attempt_one_cert(&mut t, &hc, 0, (&lx, &ly, &[0; 32], &[0; 32]), true, false);
        assert_eq!(outcome_name(&o), want, "{case}");
        // The data keys need a second login.
        let logins = 1 + usize::from(matches!(case, "data-key dead bus" | "success"));
        assert_released_once(case, &t.log, logins);
    }
}

// UT2, AACS 2.0 half: the same invariant on the native P-256 AKE.
#[test]
fn agid_released_exactly_once_on_every_ake_error_v2() {
    type Setup = fn(&mut DriveEmuP256, &mut Vec<u8>);
    let cases: [AkeCase<Setup>; 7] = [
        (
            "step5 bad LA signature",
            |_, c| c[120] ^= 0xFF,
            None,
            "Reject",
        ),
        (
            "step5 unknown cert type",
            |_, c| c[0] = 0x12,
            None,
            "Reject",
        ),
        (
            "step6 off-curve point",
            |e, _| e.off_curve_point = true,
            None,
            "Reject",
        ),
        (
            "step6 bad signature",
            |e, _| e.bad_step6_sig = true,
            None,
            "Reject",
        ),
        (
            "stop mid-AKE",
            |_, _| {},
            Some(send_key_fmt(0x01)),
            "Transport",
        ),
        ("VID unavailable", |_, _| {}, None, "VidUnavailable"),
        (
            "stop at end of AKE",
            |_, _| {},
            Some(send_key_fmt(0x02)),
            "Transport",
        ),
    ];
    for (case, setup, cancel_after, want) in cases {
        let (la_priv, la_x, la_y) = generate_host_key_pair_p256();
        let (lt_priv, lt_x, lt_y) = generate_host_key_pair_p256();
        let mut cert = p256_synth_cert(0x11, &lt_x, &lt_y, &la_priv);
        let (host_priv, hx, hy) = generate_host_key_pair_p256();
        let hc = HostCert {
            private_key: [0u8; 20],
            certificate: Vec::new(),
            private_key_v2: Some(host_priv),
            certificate_v2: Some(p256_synth_cert(0x11, &hx, &hy, &la_priv)),
        };
        let mut emu = DriveEmuP256::new(lt_priv, Vec::new());
        setup(&mut emu, &mut cert);
        emu.cert = cert;
        let mut t = StopFake::new(emu);
        t.cancel_after = cancel_after;
        let la = (&[0u8; 20], &[0u8; 20], &la_x, &la_y);
        let o = attempt_one_cert(&mut t, &hc, 0, la, false, true);
        assert_eq!(outcome_name(&o), want, "{case}");
        assert_released_once(case, &t.log, 1);
    }
}

// UT3 (stop-design-v5 §5.2): "the 0x3F precedes the fallback's first CDB" —
// the 1.0 AGID is released right after its failed VID read, before P-256.
#[test]
fn agid_released_before_p256_fallthrough() {
    let drive = HybridDrive::new();
    let (l1, l2) = ((drive.la1_x, drive.la1_y), (drive.la2_x, drive.la2_y));
    let v1 = dummy_cert();
    let (hv2_priv, hv2_x, hv2_y) = generate_host_key_pair_p256();
    let (throwaway_la, _, _) = generate_host_key_pair_p256();
    let hc = HostCert {
        private_key: v1.private_key,
        certificate: v1.certificate.clone(),
        private_key_v2: Some(hv2_priv),
        certificate_v2: Some(p256_synth_cert(0x11, &hv2_x, &hv2_y, &throwaway_la)),
    };
    let mut t = StopFake::new(drive);
    let la = (&l1.0, &l1.1, &l2.0, &l2.1);
    let o = attempt_one_cert(&mut t, &hc, 0, la, true, true);
    assert_eq!(outcome_name(&o), "Ok", "the P-256 fallback completes");
    assert!(t.inner.reached_p256);
    let v = t
        .log
        .iter()
        .position(|e| matches!(e, Ev::Exec(c) if is_vid_read(c)));
    let v = v.expect("the 1.0 VID read");
    assert!(
        matches!(&t.log[v + 1], Ev::Cleanup(c) if is_agid_release(c)),
        "the 1.0 AGID release must be the very next CDB: {:?}",
        t.log.get(v + 1)
    );
    let (allocs, held) = agid_ledger(&t.log);
    // Three logins: the 1.0 AKE (VID MAC fails), then the P-256 AKE for the Volume ID, then
    // a second P-256 login for the data keys. One release per allocation.
    assert_eq!((allocs, held), (3, false), "one release per allocation");
}

// UT5, AACS half (stop-design-v5 §5.2): "zero invalidate CDBs after a cancel"
// — the pre-allocation invalidate loop uses `execute`, so it is refused.
#[test]
fn aacs_invalidate_loop_refused_after_cancel() {
    let emu = DriveEmu::new();
    let (lx, ly) = (emu.la_x, emu.la_y);
    let mut t = StopFake::new(emu);
    t.cancelled = true;
    let r = run_cert_handshake_with_anchors(
        &mut t,
        &[dummy_cert()],
        (&lx, &ly),
        (&[0; 32], &[0; 32]),
        false,
    );
    assert_eq!(r.unwrap_err(), CertRouteFailure::Transport);
    assert!(
        t.execs().is_empty(),
        "no CDB reached the drive: {:?}",
        t.log
    );
    assert!(
        t.cleanups().is_empty(),
        "no AGID was allocated, so none released"
    );
    assert!(t.inner.cdbs.is_empty());
}

// UT9, backoff half (stop-design-v5 §5.2): "a cancel during the 1 s backoff
// (`aacs/handshake.rs:1746`) … returns ≤ 1 s", via the transport's `pause`.
#[test]
fn per_cert_backoff_uses_pause() {
    let mut emu = DriveEmu::new();
    emu.revoke_cert_sends = 1; // cert 1 rejected, so cert 2 waits the backoff
    emu.serve_data_keys = true;
    let (lx, ly) = (emu.la_x, emu.la_y);
    let mut t = StopFake::new(emu);
    t.cancel_on_pause = true;
    let t0 = std::time::Instant::now();
    let r = run_cert_handshake_with_anchors(
        &mut t,
        &[dummy_cert(), dummy_cert()],
        (&lx, &ly),
        (&[0; 32], &[0; 32]),
        false,
    );
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(1),
        "returns ≤ 1 s"
    );
    assert_eq!(r.unwrap_err(), CertRouteFailure::Transport, "a Stop aborts");
    let backoff = std::time::Duration::from_millis(1000);
    assert_eq!(
        t.log.last(),
        Some(&Ev::PauseRefused(backoff)),
        "{:?}",
        t.log
    );
    assert_eq!(
        t.inner.certs_sent.len(),
        1,
        "cert 2 never reached the drive"
    );
}
#[test]
fn certificate_diagnostic_id_is_bounded_and_uses_only_the_host_identifier() {
    assert_eq!(super::cert_host_id_hex(&[0; 9]), "unknown");
    let mut certificate = [0xaa; 32];
    certificate[4..10].copy_from_slice(&[0, 1, 2, 0xfd, 0xfe, 0xff]);
    assert_eq!(super::cert_host_id_hex(&certificate), "000102fdfeff");
}

// ── Mutation-hardening: exact boundaries and known answers ──────────────

#[test]
fn cert_host_id_hex_accepts_a_cert_exactly_ten_bytes_long() {
    let cert = [0, 0, 0, 0, 1, 2, 3, 4, 5, 6];
    assert_eq!(cert_host_id_hex(&cert), "010203040506");
    assert_eq!(cert_host_id_hex(&cert[..9]), "unknown");
}

#[test]
fn cert_public_keys_are_read_from_a_cert_ending_exactly_at_the_key() {
    let c52: Vec<u8> = (1..=52).collect();
    let (x, y) = cert_pub_key(&c52);
    assert_eq!(x[..], c52[12..32]);
    assert_eq!(y[..], c52[32..52]);

    let c68: Vec<u8> = (1..=68).collect();
    let (x, y) = cert_pub_key_p256(&c68);
    assert_eq!(x[..], c68[4..36]);
    assert_eq!(y[..], c68[36..68]);
}

#[test]
fn keypair_matches_needs_both_coordinates_and_a_52_byte_cert() {
    let mut one = [0u8; 20];
    one[19] = 1;
    let mut cert = vec![0u8; 52];
    cert[12..32].copy_from_slice(&EC_GX);
    cert[32..52].copy_from_slice(&EC_GY);
    assert!(aacs1_keypair_matches(&one, &cert), "1*G is the generator");
    assert!(!aacs1_keypair_matches(&one, &cert[..51]));

    let mut wrong_y = cert.clone();
    wrong_y[32..52].fill(0);
    assert!(
        !aacs1_keypair_matches(&one, &wrong_y),
        "x alone is not enough"
    );
    let mut wrong_x = cert;
    wrong_x[12..32].fill(0);
    assert!(
        !aacs1_keypair_matches(&one, &wrong_x),
        "y alone is not enough"
    );
}

#[test]
fn key_cdbs_carry_the_high_length_byte() {
    for cdb in [
        cdb_report_key(1, 0x01, 0x0123),
        cdb_send_key(1, 0x01, 0x0123),
        cdb_report_disc_structure(1, 0x80, 0x0123),
    ] {
        assert_eq!([cdb[8], cdb[9]], [0x01, 0x23]);
        assert_eq!(cdb[10] >> 6, 1);
    }
}

#[test]
fn generated_aacs1_host_keys_are_reduced_and_match_their_public_point() {
    let n = BigUint::from_bytes_be(&EC_N);
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let g = EcPoint::from_bytes(&EC_GX, &EC_GY);
    for _ in 0..32 {
        let (key, x, y) = generate_host_key_pair();
        let d = BigUint::from_bytes_be(&key);
        assert!(!d.is_zero() && d < n, "private scalar must lie in [1, n)");
        let q = ec_mul(&d, &g, &a, &p);
        assert_eq!(BigUint::from_bytes_be(&x), q.x);
        assert_eq!(BigUint::from_bytes_be(&y), q.y);
    }
}

#[test]
fn ecdsa_verify_rejects_s_not_reduced_mod_n() {
    let n = BigUint::from_bytes_be(&EC_N);
    let limit = BigUint::one() << 160usize;
    let (priv_key, px, py) = generate_host_key_pair();
    loop {
        let (r, s) = ecdsa_sign(&priv_key, b"payload");
        assert!(ecdsa_verify(&px, &py, &r, &s, b"payload"));
        let bumped = BigUint::from_bytes_be(&s) + &n;
        if bumped >= limit {
            continue;
        }
        let mut s2 = [0u8; 20];
        s2.copy_from_slice(&to_bytes_be_padded(&bumped, 20));
        assert!(!ecdsa_verify(&px, &py, &r, &s2, b"payload"));
        break;
    }
}

#[test]
fn ecdsa_verify_p256_rejects_s_not_reduced_mod_n() {
    let n = BigUint::from_bytes_be(&P256_N);
    let (priv_key, px, py) = generate_host_key_pair_p256();
    let (r, s) = ecdsa_sign_p256(&priv_key, b"payload");
    assert!(ecdsa_verify_p256(&px, &py, &r, &s, b"payload"));
    let bumped = (BigUint::from_bytes_be(&s) + &n).to_bytes_be();
    assert!(!ecdsa_verify_p256(&px, &py, &r, &bumped, b"payload"));
}

fn aes_cmac_16_reference(data: &[u8; 16], key: &[u8; 16]) -> ([u8; 16], bool) {
    use aes::Aes128;
    use aes::cipher::{Array, BlockCipherEncrypt, KeyInit};
    let cipher = Aes128::new(&(*key).into());
    let mut l: Array<u8, _> = [0u8; 16].into();
    cipher.encrypt_block(&mut l);
    let mut l_bytes = [0u8; 16];
    l_bytes.copy_from_slice(&l);
    let l_val = u128::from_be_bytes(l_bytes);
    let carry = l_val >> 127 == 1;
    let k1 = (l_val << 1) ^ if carry { 0x87 } else { 0 };
    let block = u128::from_be_bytes(*data) ^ k1;
    let mut ga: Array<u8, _> = block.to_be_bytes().into();
    cipher.encrypt_block(&mut ga);
    let mut mac = [0u8; 16];
    mac.copy_from_slice(&ga);
    (mac, carry)
}

#[test]
fn aes_cmac_16_matches_an_independent_u128_reference_with_and_without_carry() {
    let (mut carried, mut plain) = (0, 0);
    for i in 0..64u32 {
        let mut key = [0u8; 16];
        let mut data = [0u8; 16];
        for j in 0..16 {
            key[j] = (i * 37 + j as u32 * 11) as u8;
            data[j] = (i * 91 + j as u32 * 5 + 3) as u8;
        }
        let (want, carry) = aes_cmac_16_reference(&data, &key);
        assert_eq!(aes_cmac_16(&data, &key), want, "key #{i}");
        if carry {
            carried += 1;
        } else {
            plain += 1;
        }
    }
    assert!(carried > 0 && plain > 0, "both subkey shapes exercised");
}

#[test]
fn allocated_agid_is_the_top_two_bits_of_the_allocation_reply() {
    for agid in 1..=3u8 {
        let mut script = vec![Reply::good(vec![0u8; 2]); 4];
        let mut alloc = vec![0u8; 8];
        alloc[7] = (agid << 6) | 0x15;
        script.push(Reply::good(alloc));

        let mut t = MockTransport::scripted(script.clone(), Reply::TransportFault);
        assert!(aacs1_ake(&mut t, &[1u8; 20], &[0u8; 92], &[0; 20], &[0; 20]).is_err());
        assert_eq!(t.cdbs[5][10] >> 6, agid, "1.0 host cert SEND KEY");
        assert_eq!(t.cdbs[6][10], (agid << 6) | 0x3F, "1.0 release");

        let mut t = MockTransport::scripted(script, Reply::TransportFault);
        assert!(
            aacs2_authenticate_p256_with_anchor(
                &mut t,
                &[1u8; 32],
                &[0u8; 132],
                &[0; 32],
                &[0; 32]
            )
            .is_err()
        );
        assert_eq!(t.cdbs[5][10] >> 6, agid, "2.0 host cert SEND KEY");
        assert_eq!(t.cdbs[6][10], (agid << 6) | 0x3F, "2.0 release");
    }
}

/// With `has_v2` false the P-256 AKE must not run even if the cert carries v2
/// credentials: a failed 1.0 VID MAC is terminal.
#[test]
fn failed_vid_mac_without_p256_permission_never_tries_p256() {
    let mut emu = DriveEmu::new();
    emu.bad_vid_mac = true;
    let (lax, lay) = (emu.la_x, emu.la_y);
    let hc = with_v2_creds(dummy_cert());
    let la = (&lax, &lay, &[0u8; 32], &[0u8; 32]);
    let outcome = attempt_one_cert(&mut emu, &hc, 0, la, true, false);
    assert_eq!(outcome_name(&outcome), "VidUnavailable");
}

// ── EC arithmetic against an independent BigInt reference ───────────────

fn modp(v: num_bigint::BigInt, p: &num_bigint::BigInt) -> num_bigint::BigInt {
    let r = v % p;
    if r.sign() == num_bigint::Sign::Minus {
        r + p
    } else {
        r
    }
}

fn ref_inv(v: &num_bigint::BigInt, p: &num_bigint::BigInt) -> num_bigint::BigInt {
    v.modpow(&(p - 2u32), p)
}

fn ref_point(
    lam: num_bigint::BigInt,
    x1: &num_bigint::BigInt,
    x2: &num_bigint::BigInt,
    y1: &num_bigint::BigInt,
    p: &num_bigint::BigInt,
) -> EcPoint {
    let x3 = modp(&lam * &lam - x1 - x2, p);
    let y3 = modp(lam * (x1 - &x3) - y1, p);
    EcPoint::new(x3.to_biguint().unwrap(), y3.to_biguint().unwrap())
}

fn ref_double(pt: &EcPoint, a: &BigUint, p: &BigUint) -> EcPoint {
    use num_bigint::BigInt;
    let (x, y, a, p) = (
        BigInt::from(pt.x.clone()),
        BigInt::from(pt.y.clone()),
        BigInt::from(a.clone()),
        BigInt::from(p.clone()),
    );
    let lam = modp((&x * &x * 3u32 + a) * ref_inv(&(&y * 2u32), &p), &p);
    ref_point(lam, &x, &x, &y, &p)
}

fn ref_add(p1: &EcPoint, p2: &EcPoint, p: &BigUint) -> EcPoint {
    use num_bigint::BigInt;
    let (x1, y1, x2, y2, p) = (
        BigInt::from(p1.x.clone()),
        BigInt::from(p1.y.clone()),
        BigInt::from(p2.x.clone()),
        BigInt::from(p2.y.clone()),
        BigInt::from(p.clone()),
    );
    let lam = modp((&y2 - &y1) * ref_inv(&modp(&x2 - &x1, &p), &p), &p);
    ref_point(lam, &x1, &x2, &y1, &p)
}

fn assert_same_point(got: &EcPoint, want: &EcPoint, what: &str) {
    assert!(!got.infinity, "{what}: not infinity");
    assert_eq!(got.x, want.x, "{what}: x");
    assert_eq!(got.y, want.y, "{what}: y");
}

fn curves() -> [(BigUint, BigUint, EcPoint); 2] {
    [
        (
            BigUint::from_bytes_be(&EC_P),
            BigUint::from_bytes_be(&EC_A),
            EcPoint::from_bytes(&EC_GX, &EC_GY),
        ),
        (
            BigUint::from_bytes_be(&P256_P),
            BigUint::from_bytes_be(&P256_A),
            EcPoint::from_bytes(&P256_GX, &P256_GY),
        ),
    ]
}

#[test]
fn ec_double_returns_reduced_coordinates_matching_the_reference() {
    for (p, a, g) in curves() {
        let mut pt = g;
        for step in 0..24 {
            let got = ec_double(&pt, &a, &p);
            let want = ref_double(&pt, &a, &p);
            assert_same_point(&got, &want, &format!("double #{step}"));
            assert!(got.x < p && got.y < p, "double #{step} is reduced");
            pt = got;
        }
    }
}

#[test]
fn ec_add_returns_reduced_coordinates_matching_the_reference() {
    for (p, a, g) in curves() {
        let two_g = ref_double(&g, &a, &p);
        let mut pts = vec![g];
        for _ in 0..10 {
            let next = ref_add(pts.last().unwrap(), &two_g, &p);
            pts.push(next);
        }
        for (i, p1) in pts.iter().enumerate() {
            for (j, p2) in pts.iter().enumerate() {
                if i == j {
                    continue;
                }
                let got = ec_add(p1, p2, &a, &p);
                let want = ref_add(p1, p2, &p);
                assert_same_point(&got, &want, &format!("add {i}+{j}"));
                assert!(got.x < p && got.y < p, "add {i}+{j} is reduced");
            }
        }
    }
}

#[test]
fn ec_double_of_the_infinity_flag_is_infinity_whatever_the_coordinates() {
    for (p, a, g) in curves() {
        let flagged = EcPoint {
            infinity: true,
            ..g
        };
        assert!(ec_double(&flagged, &a, &p).infinity);
    }
}

#[test]
fn point_on_curve_rejects_coordinates_outside_the_field() {
    let p = BigUint::from_bytes_be(&EC_P);
    let a = BigUint::from_bytes_be(&EC_A);
    let b = BigUint::from_bytes_be(&EC_B);
    let gx = BigUint::from_bytes_be(&EC_GX);
    let gy = BigUint::from_bytes_be(&EC_GY);
    assert!(point_on_curve(&gx, &gy, &a, &b, &p));
    assert!(!point_on_curve(&(&gx + &p), &gy, &a, &b, &p), "x >= p");
    assert!(!point_on_curve(&gx, &(&gy + &p), &a, &b, &p), "y >= p");
}
