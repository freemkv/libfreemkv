use super::*;
use mock::{MockTransport, Reply};

#[test]
fn agid_guard_debug_and_shared_transport_access_preserve_identity() {
    let mut transport = MockTransport::always(Reply::TransportFault);
    let mut release = [0; 12];
    release[0] = SCSI_REPORT_KEY;
    release[10] = 0xbf;
    let guard = AgidGuard::new(&mut transport, 2, release);
    assert_eq!(format!("{guard:?}"), "AgidGuard { agid: 2, armed: true }");
    let _shared: &dyn ScsiTransport = &*guard;
}

// The fixture must honour the contract it tests: a drive sense is `Ok`
// with non-zero status, a bus fault is `Err`. If this drifts, every
// transport-contract test built on it silently stops testing anything.
#[test]
fn mock_transport_expresses_the_three_contract_outcomes() {
    let mut t = MockTransport::scripted(
        vec![
            Reply::good(vec![0xAB; 4]),
            Reply::illegal_request(),
            Reply::zero_transfer(4),
        ],
        Reply::TransportFault,
    );
    let mut buf = [0u8; 4];

    let r = t
        .execute(&[0x3C], DataDirection::FromDevice, &mut buf, 0)
        .expect("data reply is Ok");
    assert_eq!(r.status, 0);
    assert_eq!(r.bytes_transferred, 4);
    assert_eq!(buf, [0xAB; 4]);

    let r = t
        .execute(&[0x3C], DataDirection::FromDevice, &mut buf, 0)
        .expect("A DRIVE SENSE IS Ok, NOT Err — the load-bearing contract");
    assert_eq!(r.status, SCSI_STATUS_CHECK_CONDITION);
    assert_eq!(r.sense[2], 0x05, "ILLEGAL REQUEST");

    let r = t
        .execute(&[0x3C], DataDirection::FromDevice, &mut buf, 0)
        .expect("a zero-length transfer is still Ok");
    assert_eq!(r.bytes_transferred, 0);

    let e = t
        .execute(&[0x3C], DataDirection::FromDevice, &mut buf, 0)
        .expect_err("a transport fault is Err");
    assert_eq!(e.status, SCSI_STATUS_TRANSPORT_FAILURE);
    assert!(e.sense.is_none(), "a bus fault carries no drive sense");

    assert_eq!(t.calls(), 4);
}

// The default: cleanup is a plain execute.
#[test]
fn default_stop_methods_preserve_plain_transport_behaviour() {
    let mut t = MockTransport::always(Reply::good(vec![0u8; 2]));

    t.execute_cleanup(&[0xA4], DataDirection::FromDevice, &mut [0u8; 2], 0)
        .expect("plain execute");
    assert_eq!(t.cdbs, vec![vec![0xA4]], "cleanup reached the drive once");
}

// SS-7 (evidence): the guard's drop sends its REPORT KEY 3Fh CDB once, via
// execute_cleanup, even after a cancel; `defuse` sends nothing.
#[test]
fn agid_guard_releases_once_via_cleanup_and_defuse_keeps_it() {
    use mock::{Ev, StopFake};
    let mut rel = [0u8; 12];
    rel[0] = SCSI_REPORT_KEY;
    rel[10] = (2 << 6) | 0x3F;
    let mut t = StopFake::new(MockTransport::always(Reply::good(vec![0u8; 8])));
    t.cancelled = true;
    drop(AgidGuard::new(&mut t, 2, rel));
    assert_eq!(t.log, vec![Ev::Cleanup(rel.to_vec())]);

    t.log.clear();
    let g = AgidGuard::new(&mut t, 2, rel);
    assert_eq!(g.agid(), 2);
    assert_eq!(g.defuse(), 2);
    assert!(t.log.is_empty(), "defuse hands the AGID over unreleased");
}

// The release buffer is the CDB's 16-bit allocation length (bytes 8-9), or 8
// when the CDB names none.
#[test]
fn agid_guard_release_buffer_follows_the_cdb_allocation_length() {
    struct Sizes(Vec<usize>);
    impl ScsiTransport for Sizes {
        fn execute(
            &mut self,
            _: &[u8],
            _: DataDirection,
            data: &mut [u8],
            _: u32,
        ) -> Result<ScsiResult> {
            self.0.push(data.len());
            Ok(ScsiResult {
                status: 0,
                bytes_transferred: 0,
                sense: [0; 32],
            })
        }
    }
    let mut t = Sizes(Vec::new());
    for (hi, lo) in [(0u8, 0u8), (0, 2), (1, 2), (1, 0)] {
        let mut release = [0u8; 12];
        release[0] = SCSI_REPORT_KEY;
        release[10] = (1 << 6) | 0x3F;
        release[8] = hi;
        release[9] = lo;
        drop(AgidGuard::new(&mut t, 1, release));
    }
    assert_eq!(t.0, [8, 2, 258, 256]);
}
