//! The certificate route: which source is asked, which certificate is sent, and the
//! reason a failure gives.

use super::tests::DriveEmu;
use super::{aacs1_host_cert_fault, test_util, v1_cert_fault};
use crate::login::scsi::mock::{Ev, MockTransport, Reply, StopFake, agid_ledger};
use crate::login::{
    CertRouteFailure, HostCertSupply, Login, ScsiTransport, SupplyStopped, Unlocked,
};
use crate::types::HostCert;
use std::collections::VecDeque;

const A: [u8; 6] = [0xFF, 0xFF, 0x80, 0x00, 0x00, 0x0A];
const B: [u8; 6] = [0xFF, 0xFF, 0x80, 0x00, 0x00, 0x0B];
const C: [u8; 6] = [0xFF, 0xFF, 0x80, 0x00, 0x00, 0x0C];

/// Key sources in order; `revoked` is the disc's list, `stop` a Stop in the next wait.
#[derive(Default)]
struct Sources {
    left: VecDeque<Vec<HostCert>>,
    asked: usize,
    revoked: Vec<[u8; 6]>,
    stop: bool,
}

impl Sources {
    fn new(sources: Vec<Vec<HostCert>>) -> Self {
        Sources {
            left: sources.into(),
            ..Default::default()
        }
    }
    fn revoking(mut self, ids: &[[u8; 6]]) -> Self {
        self.revoked = ids.to_vec();
        self
    }
}

impl HostCertSupply for Sources {
    fn next_source(&mut self) -> Result<Option<Vec<HostCert>>, SupplyStopped> {
        if self.stop {
            return Err(SupplyStopped);
        }
        let next = self.left.pop_front();
        self.asked += usize::from(next.is_some());
        Ok(next)
    }
    fn is_revoked(&self, host_id: &[u8; 6]) -> bool {
        self.revoked.contains(host_id)
    }
}

fn route(
    t: &mut dyn ScsiTransport,
    sources: &mut Sources,
) -> std::result::Result<Unlocked, CertRouteFailure> {
    test_util::login().unlock_from(t, sources)
}

/// A drive that serves everything once a login passes; the waits take no time.
fn drive(setup: impl FnOnce(&mut DriveEmu)) -> StopFake<DriveEmu> {
    let mut emu = DriveEmu::new();
    emu.serve_data_keys = true;
    setup(&mut emu);
    StopFake::new(emu)
}

fn sent(t: &StopFake<DriveEmu>) -> Vec<Vec<u8>> {
    t.inner.certs_sent.clone()
}

fn pauses(t: &StopFake<DriveEmu>) -> Vec<std::time::Duration> {
    t.log
        .iter()
        .filter_map(|e| match e {
            Ev::Pause(d) => Some(*d),
            _ => None,
        })
        .collect()
}

const SECOND: std::time::Duration = std::time::Duration::from_secs(1);

type Spoil = fn(&mut HostCert);
type Break = fn(&mut DriveEmu);
/// A source's certificates, the revoked hosts, and the certificate that must be sent.
type PickCase<'a> = (Vec<HostCert>, &'a [[u8; 6]], &'a HostCert);

#[test]
fn a_source_that_opens_the_drive_is_the_last_one_asked() {
    let a = test_util::host_cert(A, true);
    let mut t = drive(|_| {});
    let mut s = Sources::new(vec![vec![a.clone()], vec![test_util::host_cert(B, true)]]);
    let out = route(&mut t, &mut s).expect("opened");
    assert_eq!(out.vid, Some([0x5A; 16]));
    assert!(out.bus_key.is_some());
    assert_eq!(s.asked, 1);
    assert_eq!(sent(&t), [&a.certificate[..]]);
    assert!(pauses(&t).is_empty(), "no wait before the first attempt");
    // A Bus-Encryption-Capable drive logs in twice: once for the Volume ID, once for the
    // data keys (the VID read ends the first login, MMC-6 4.22.4.2).
    assert_eq!(agid_ledger(&t.log), (2, false));
}

/// Each check alone keeps a certificate from the drive. Everything else about it is right,
/// the signature included.
#[test]
fn a_certificate_that_fails_one_check_is_never_sent() {
    // Signed by the tests' own LA, which the built-in key must not accept.
    let foreign = aacs1_host_cert_fault(&test_util::host_cert(A, true));
    assert_eq!(foreign, Some("LA signature"));
    let (x, y) = test_util::la_anchor();
    let spoil: [(&str, Spoil); 5] = [
        ("length", |hc| hc.certificate.truncate(91)),
        ("type", |hc| {
            hc.certificate[0] = 0x01;
            test_util::sign(&mut hc.certificate);
        }),
        ("length field", |hc| {
            hc.certificate[3] = 0x5B;
            test_util::sign(&mut hc.certificate);
        }),
        ("LA signature", |hc| hc.certificate[91] ^= 1),
        ("private key", |hc| {
            hc.private_key = test_util::host_cert(B, true).private_key;
        }),
    ];
    for (check, spoil) in spoil {
        let mut hc = test_util::host_cert(A, true);
        assert_eq!(v1_cert_fault(&hc, (&x, &y)), None);
        spoil(&mut hc);
        assert_eq!(v1_cert_fault(&hc, (&x, &y)), Some(check));
        let mut t = MockTransport::always(Reply::TransportFault);
        let r = route(&mut t, &mut Sources::new(vec![vec![hc]]));
        assert_eq!(
            r.unwrap_err(),
            CertRouteFailure::NoUsableHostCert,
            "{check}"
        );
        assert_eq!(t.calls(), 0, "{check}: no drive command");
    }
}

/// An unusable certificate does not use up its source's turn.
#[test]
fn a_valid_certificate_behind_an_invalid_one_is_picked() {
    let mut bad = test_util::host_cert(A, true);
    bad.certificate[91] ^= 1;
    let good = test_util::host_cert(B, true);
    let mut t = drive(|_| {});
    route(&mut t, &mut Sources::new(vec![vec![bad, good.clone()]])).expect("opened");
    assert_eq!(sent(&t), [&good.certificate[..]]);
}

/// The real authority is the only one a normal login trusts.
#[test]
fn a_normal_login_does_not_trust_the_synthetic_authority() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let mut s = Sources::new(vec![vec![test_util::host_cert(A, true)]]);
    let r = Login::new().unlock_from(&mut t, &mut s);
    assert_eq!(r.unwrap_err(), CertRouteFailure::NoUsableHostCert);
    assert_eq!(t.calls(), 0);
}

#[test]
fn a_refused_source_is_not_asked_for_its_second_certificate() {
    let [a, b, c] = [A, B, C].map(|id| test_util::host_cert(id, true));
    let mut t = drive(|e| e.revoke_cert_sends = 1);
    let mut s = Sources::new(vec![vec![a.clone(), b], vec![c.clone()]]);
    route(&mut t, &mut s).expect("the second source opens the drive");
    assert_eq!(sent(&t), [a.certificate.clone(), c.certificate.clone()]);
    assert_eq!(pauses(&t), [SECOND]);
    // One login for the refused A, then two for C (Volume ID, then data keys).
    assert_eq!(agid_ledger(&t.log), (3, false));
}

/// A drive may refuse a certificate late: an empty drive certificate, or a failed step
/// after the certificates, also passes the turn to the next source.
#[test]
fn a_late_failure_asks_the_next_source() {
    let [a, b] = [A, B].map(|id| test_util::host_cert(id, true));
    let mut t = drive(|e| e.zero_drive_cert_reads = 1);
    route(
        &mut t,
        &mut Sources::new(vec![vec![a.clone()], vec![b.clone()]]),
    )
    .expect("the second source opens the drive");
    assert_eq!(sent(&t).len(), 2);

    let mut t = drive(|e| e.bad_step6_sig = true);
    let r = route(&mut t, &mut Sources::new(vec![vec![a], vec![b]]));
    assert_eq!(r.unwrap_err(), CertRouteFailure::HostCertRejected);
    assert_eq!(sent(&t).len(), 2);
    assert_eq!(agid_ledger(&t.log), (2, false));
}

#[test]
fn a_certificate_on_the_disc_s_list_is_passed_over() {
    let [a, b] = [A, B].map(|id| test_util::host_cert(id, true));
    for sources in [
        vec![vec![a.clone()], vec![b.clone()]],
        vec![vec![a.clone(), b.clone()]],
    ] {
        let mut t = drive(|_| {});
        let mut s = Sources::new(sources).revoking(&[A]);
        route(&mut t, &mut s).expect("opened");
        assert_eq!(sent(&t), [&b.certificate[..]]);
    }
}

#[test]
fn a_listed_certificate_is_sent_last_and_only_when_nothing_else_was() {
    let [a, b] = [A, B].map(|id| test_util::host_cert(id, true));
    // Nothing else exists: the first listed one is sent, once.
    let mut t = drive(|_| {});
    let mut s = Sources::new(vec![vec![a.clone()], vec![], vec![b.clone()]]).revoking(&[A, B]);
    route(&mut t, &mut s).expect("this drive does not enforce the list");
    assert_eq!(s.asked, 3, "every source is asked first");
    assert_eq!(sent(&t), [&a.certificate[..]]);

    let mut t = drive(|e| e.revoke_cert_sends = 9);
    let mut s = Sources::new(vec![vec![a.clone()], vec![b.clone()]]).revoking(&[A, B]);
    let r = route(&mut t, &mut s);
    assert_eq!(r.unwrap_err(), CertRouteFailure::HostCertRejected);
    assert_eq!(sent(&t), [&a.certificate[..]]);

    // Another one was sent and refused: the listed one stays home.
    let mut t = drive(|e| e.revoke_cert_sends = 9);
    let mut s = Sources::new(vec![vec![a], vec![b.clone()]]).revoking(&[A]);
    let r = route(&mut t, &mut s);
    assert_eq!(r.unwrap_err(), CertRouteFailure::HostCertRejected);
    assert_eq!(sent(&t), [&b.certificate[..]]);
}

#[test]
fn the_pick_prefers_unlisted_then_bus_encryption_capable_then_the_source_s_order() {
    let plain = test_util::host_cert(A, false);
    let [first, second] = [B, C].map(|id| test_util::host_cert(id, true));
    let all = vec![plain.clone(), first.clone(), second.clone()];
    let cases: [PickCase; 4] = [
        (all.clone(), &[], &first),
        (all.clone(), &[B], &second),
        (all, &[B, C], &plain),
        (vec![plain.clone()], &[], &plain),
    ];
    for (certs, revoked, want) in cases {
        let mut t = drive(|_| {});
        let mut s = Sources::new(vec![certs]).revoking(revoked);
        route(&mut t, &mut s).expect("opened");
        assert_eq!(sent(&t), [&want.certificate[..]], "{revoked:02x?}");
    }
}

/// A failure no other certificate can cure ends the route with its own reason.
#[test]
fn a_failure_of_the_drive_does_not_ask_the_next_source() {
    let sources = || {
        Sources::new(vec![
            vec![test_util::host_cert(A, true)],
            vec![test_util::host_cert(B, true)],
        ])
    };
    let cases: [(Break, CertRouteFailure); 4] = [
        (|e| e.cert[60] ^= 1, CertRouteFailure::DriveCertInvalid),
        (|e| e.cert[0] = 0x11, CertRouteFailure::DriveCertInvalid),
        (|e| e.bad_vid_mac = true, CertRouteFailure::VidUnavailable),
        (|e| e.fault_on_vid_read = true, CertRouteFailure::Transport),
    ];
    for (setup, want) in cases {
        let mut t = drive(setup);
        let mut s = sources();
        assert_eq!(route(&mut t, &mut s).unwrap_err(), want);
        assert_eq!((s.asked, sent(&t).len()), (1, 1), "{want:?}");
        assert_eq!(agid_ledger(&t.log), (1, false), "{want:?}");
    }

    let mut t = MockTransport::always(Reply::illegal_request());
    let mut s = sources();
    let r = route(&mut t, &mut s);
    assert_eq!(r.unwrap_err(), CertRouteFailure::DriveFault, "no AGID");

    // A drive that refuses the medium's format (ILLEGAL REQUEST / ASC 0x30) — a UHD disc in
    // an AACS 1.0 drive — is told apart from a generic fault, so the app can explain it.
    let mut t = MockTransport::always(Reply::incompatible_medium());
    let mut s = sources();
    assert_eq!(
        route(&mut t, &mut s).unwrap_err(),
        CertRouteFailure::DriveIncompatible,
        "incompatible medium, not a generic drive fault"
    );
    assert_eq!(s.asked, 1, "no other source can help an incompatible drive");
    assert_eq!(
        (s.asked, t.calls()),
        (1, 5),
        "4 invalidations, 1 allocation"
    );
}

#[test]
fn the_same_certificate_from_two_sources_is_sent_once() {
    let a = test_util::host_cert(A, true);
    let mut t = drive(|e| e.revoke_cert_sends = 9);
    let mut s = Sources::new(vec![vec![a.clone()], vec![a.clone()]]);
    let r = route(&mut t, &mut s);
    assert_eq!(r.unwrap_err(), CertRouteFailure::HostCertRejected);
    assert_eq!(s.asked, 2);
    assert_eq!(sent(&t), [&a.certificate[..]]);
    assert!(pauses(&t).is_empty(), "no wait for an attempt not made");
}

/// What was sent already does not hide the other certificates of a source.
#[test]
fn a_source_with_a_tried_certificate_still_gives_its_other_one() {
    let [a, b] = [A, B].map(|id| test_util::host_cert(id, true));
    let mut t = drive(|e| e.revoke_cert_sends = 1);
    let mut s = Sources::new(vec![vec![a.clone()], vec![a.clone(), b.clone()]]);
    route(&mut t, &mut s).expect("the second source's own certificate opens the drive");
    assert_eq!(sent(&t), [a.certificate.clone(), b.certificate.clone()]);
}

#[test]
fn at_most_three_attempts_reach_the_drive_a_second_apart() {
    let mut t = drive(|e| e.revoke_cert_sends = 9);
    let mut s = Sources::new(
        (0..5)
            .map(|i| vec![test_util::host_cert([0, 0, 0, 0, 0, i], true)])
            .collect(),
    );
    let r = route(&mut t, &mut s);
    assert_eq!(r.unwrap_err(), CertRouteFailure::HostCertRejected);
    assert_eq!((s.asked, sent(&t).len()), (3, 3));
    assert_eq!(pauses(&t), [SECOND; 2]);
    assert_eq!(agid_ledger(&t.log), (3, false));
}

#[test]
fn no_certificate_at_all_is_its_own_reason() {
    for sources in [vec![], vec![vec![], vec![]]] {
        let mut t = MockTransport::always(Reply::TransportFault);
        let r = route(&mut t, &mut Sources::new(sources));
        assert_eq!(r.unwrap_err(), CertRouteFailure::NoHostCert);
        assert_eq!(t.calls(), 0);
    }
}

#[test]
fn a_stop_ends_the_route_in_a_source_s_wait_and_between_attempts() {
    let mut s = Sources::new(vec![]);
    s.stop = true;
    let mut t = drive(|_| {});
    assert_eq!(
        route(&mut t, &mut s).unwrap_err(),
        CertRouteFailure::Stopped
    );
    assert!(t.log.is_empty());

    let mut t = drive(|e| e.revoke_cert_sends = 1);
    t.cancel_on_pause = true;
    let mut s = Sources::new(vec![
        vec![test_util::host_cert(A, true)],
        vec![test_util::host_cert(B, true)],
    ]);
    assert_eq!(
        route(&mut t, &mut s).unwrap_err(),
        CertRouteFailure::Stopped
    );
    assert_eq!(sent(&t).len(), 1);
    assert_eq!(t.log.last(), Some(&Ev::PauseRefused(SECOND)));
}

// ── The Pre-recorded Media Serial Number: a call of its own ─────────────────

const SERIAL: [u8; 16] = [4, 0xA1, 0xB2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

fn serial(
    t: &mut dyn ScsiTransport,
    sources: &mut Sources,
) -> std::result::Result<Option<[u8; 16]>, CertRouteFailure> {
    test_util::login().read_media_serial(t, sources)
}

/// The READ DISC STRUCTURE formats the drive was asked for.
fn formats(t: &StopFake<DriveEmu>) -> Vec<u8> {
    let reads = t.inner.cdbs.iter().filter(|c| c[0] == 0xAD);
    reads.map(|c| c[7]).collect()
}

fn one_source() -> Sources {
    Sources::new(vec![vec![test_util::host_cert(A, true)]])
}

#[test]
fn the_serial_number_takes_one_login_and_one_read() {
    let mut t = drive(|e| e.serial = Some(SERIAL));
    assert_eq!(serial(&mut t, &mut one_source()), Ok(Some(SERIAL)));
    assert_eq!(formats(&t), [0x81]);
    assert_eq!(agid_ledger(&t.log), (1, false), "the AGID is released");
}

/// What a scan or a rip runs never asks for the number, also on a disc that has one.
#[test]
fn an_unlock_never_asks_for_the_serial_number() {
    let mut t = drive(|e| e.serial = Some(SERIAL));
    route(&mut t, &mut one_source()).expect("opened");
    assert_eq!(formats(&t), [0x80, 0x84]);
}

/// A disc without the number, one the drive answers with filler, and a value whose MAC does
/// not fit the bus key (Common book 0.953, 4.5 step 6) are all "no number".
#[test]
fn a_disc_without_a_serial_number_gives_none() {
    let two = || {
        let ids = [A, B];
        Sources::new(ids.map(|id| vec![test_util::host_cert(id, true)]).into())
    };
    let cases: [Break; 4] = [
        |e| e.serial = None,
        |e| e.serial = Some([0; 16]),
        |e| e.serial = Some([0xFF; 16]),
        |e| (e.serial, e.bad_vid_mac) = (Some(SERIAL), true),
    ];
    for (i, setup) in cases.into_iter().enumerate() {
        let mut t = drive(setup);
        assert_eq!(serial(&mut t, &mut two()), Ok(None), "case {i}");
        assert_eq!(formats(&t), [0x81], "case {i}: one login is enough");
        assert_eq!(agid_ledger(&t.log), (1, false), "case {i}");
    }
}

#[test]
fn without_a_login_there_is_no_serial_number() {
    let mut t = drive(|e| e.serial = Some(SERIAL));
    assert_eq!(serial(&mut t, &mut Sources::new(vec![])), Ok(None));
    assert!(t.inner.cdbs.is_empty(), "no certificate, no command");

    // A refused certificate: the next source's is tried a second later, three at most.
    let mut t = drive(|e| (e.serial, e.revoke_cert_sends) = (Some(SERIAL), 1));
    let sources = || {
        let ids = [A, B, C, [9; 6]];
        Sources::new(ids.map(|id| vec![test_util::host_cert(id, true)]).into())
    };
    assert_eq!(serial(&mut t, &mut sources()), Ok(Some(SERIAL)));
    assert_eq!(pauses(&t), [SECOND]);
    let mut t = drive(|e| (e.serial, e.revoke_cert_sends) = (Some(SERIAL), 9));
    assert_eq!(serial(&mut t, &mut sources()), Ok(None));
    assert_eq!((sent(&t).len(), formats(&t).len()), (3, 0));
}

/// The same certificates are sent, and held back, as for an unlock.
#[test]
fn the_serial_number_login_picks_its_certificates_as_an_unlock_does() {
    let [a, b] = [A, B].map(|id| test_util::host_cert(id, true));
    let mut t = drive(|e| (e.serial, e.revoke_cert_sends) = (Some(SERIAL), 1));
    let again = || vec![a.clone()];
    let mut s = Sources::new(vec![again(), again(), again(), vec![b.clone()]]);
    assert_eq!(serial(&mut t, &mut s), Ok(Some(SERIAL)));
    assert_eq!(sent(&t), [a.certificate.clone(), b.certificate.clone()]);

    let mut t = drive(|e| e.serial = Some(SERIAL));
    let mut s = Sources::new(vec![vec![a.clone()], vec![b.clone()]]).revoking(&[A]);
    assert_eq!(serial(&mut t, &mut s), Ok(Some(SERIAL)));
    assert_eq!(sent(&t), [&b.certificate[..]], "the listed one stays home");

    // Nothing but a listed one: this drive does not enforce the list.
    let mut t = drive(|e| e.serial = Some(SERIAL));
    let mut s = Sources::new(vec![vec![a.clone()]]).revoking(&[A]);
    assert_eq!(serial(&mut t, &mut s), Ok(Some(SERIAL)));
}

/// What no certificate can cure ends the serial number's login after one attempt.
#[test]
fn a_failure_of_the_drive_ends_the_serial_number_login() {
    let sources = || {
        let ids = [A, B];
        Sources::new(ids.map(|id| vec![test_util::host_cert(id, true)]).into())
    };
    for reply in [Reply::illegal_request(), Reply::incompatible_medium()] {
        let mut t = MockTransport::always(reply);
        let mut s = sources();
        assert_eq!(serial(&mut t, &mut s), Ok(None));
        assert_eq!((s.asked, t.calls()), (1, 5));
    }
    let mut t = drive(|e| (e.serial, e.cert[60]) = (Some(SERIAL), e.cert[60] ^ 1));
    let mut s = sources();
    assert_eq!(serial(&mut t, &mut s), Ok(None));
    assert_eq!((s.asked, sent(&t).len()), (1, 1));

    let mut t = MockTransport::always(Reply::TransportFault);
    let r = serial(&mut t, &mut sources());
    assert_eq!(r, Err(CertRouteFailure::Transport), "dead during the login");
}

#[test]
fn a_dead_bus_and_a_stop_end_the_serial_number_read() {
    let mut t = drive(|e| (e.serial, e.fault_on_vid_read) = (Some(SERIAL), true));
    let r = serial(&mut t, &mut one_source());
    assert_eq!(r, Err(CertRouteFailure::Transport));
    let mut stopped = one_source();
    stopped.stop = true;
    let r = serial(&mut drive(|_| {}), &mut stopped);
    assert_eq!(r, Err(CertRouteFailure::Stopped));
}
