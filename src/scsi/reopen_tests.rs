//! Which drive may be reopened after a fault, and how the wait for it ends.

use super::*;
use crate::error::Error;

// A drive of one model at `place`, opened there as `node`.
fn drive(node: &str, place: &str, serial: &str) -> SeenDrive {
    SeenDrive {
        node: node.into(),
        entry: String::new(),
        place: place.into(),
        vendor: "VENDOR".into(),
        model: "BD-RW TEST-A".into(),
        firmware: "1.02".into(),
        serial: serial.into(),
    }
}

fn other_model(mut d: SeenDrive) -> SeenDrive {
    d.model = "BD-RW TEST-B".into();
    d
}

fn found_node(target: &mut ReopenTarget, present: &[SeenDrive]) -> Option<String> {
    target.find(present).map(|d| d.node)
}

#[test]
fn the_drive_is_found_again_in_its_place() {
    let a = drive("sg1", "port-1", "");
    let b = other_model(drive("sg2", "port-2", ""));
    let mut target = ReopenTarget::new(a.clone(), &[a.clone(), b.clone()]);
    assert_eq!(target.find(&[a.clone(), b.clone()]), Some(a));
    // Back under another number.
    let renumbered = drive("sg5", "port-1", "");
    assert_eq!(
        found_node(&mut target, &[b.clone(), renumbered]),
        Some("sg5".into())
    );
    // Not back yet; another model never stands in for it, not even in its place.
    assert_eq!(target.find(&[]), None);
    assert_eq!(target.find(std::slice::from_ref(&b)), None);
    let took_its_place = other_model(drive("sg1", "port-1", ""));
    assert_eq!(target.find(&[took_its_place]), None);
}

// A drive elsewhere without a serial number may be one plugged in after the fault, while the
// lost one never comes back: it is the only match on the system, and the wrong drive.
#[test]
fn a_drive_without_a_serial_is_not_looked_for_elsewhere() {
    let a = drive("sg1", "port-1", "");
    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    let late = drive("sg1", "port-2", "");
    assert_eq!(target.find(std::slice::from_ref(&late)), None);
    assert_eq!(target.find(&[late]), None, "nor by a later command");
    assert_eq!(target.find(std::slice::from_ref(&a)), Some(a));
    // A serial number names it anywhere.
    let a = drive("sg1", "port-1", "S1");
    let mut target = ReopenTarget::new(a.clone(), &[a]);
    let moved = drive("sg6", "port-9", "S1");
    assert_eq!(found_node(&mut target, &[moved]), Some("sg6".into()));
}

// Two identical drives, a disc in each, and the faulted one is still off the bus: the other is
// the only match on the system, and it is the wrong drive.
#[test]
fn an_identical_drive_is_never_taken_for_the_lost_one() {
    let (a, b) = (drive("sg1", "port-1", ""), drive("sg2", "port-2", ""));
    let both = [a.clone(), b.clone()];
    let mut target = ReopenTarget::new(a.clone(), &both);
    assert_eq!(target.find(std::slice::from_ref(&b)), None);
    // A number says nothing: here the twin took over the lost drive's.
    assert_eq!(target.find(&[drive("sg1", "port-2", "")]), None);
    // Back in its own place it is known again; elsewhere it could be either.
    assert_eq!(
        found_node(&mut target, &[b.clone(), drive("sg3", "port-1", "")]),
        Some("sg3".into())
    );
    assert_eq!(target.find(&[b, drive("sg3", "port-9", "")]), None);
}

#[test]
fn serial_numbers_tell_identical_drives_apart() {
    let (a, b) = (drive("sg1", "port-1", "S1"), drive("sg2", "port-2", "S2"));
    let mut target = ReopenTarget::new(a.clone(), &[a, b.clone()]);
    assert_eq!(target.find(std::slice::from_ref(&b)), None);
    let moved = drive("sg3", "port-9", "S1");
    assert_eq!(
        found_node(&mut target, &[b, moved]),
        Some("sg3".into()),
        "the serial names it wherever it is plugged in"
    );
    // The twin plugged into the lost drive's port.
    assert_eq!(target.find(&[drive("sg1", "port-1", "S2")]), None);

    // One number on both drives (cheap bridges ship that way), or none on one: no proof.
    for twin_serial in ["S1", ""] {
        let a = drive("sg1", "port-1", "S1");
        let b = drive("sg2", "port-2", twin_serial);
        let mut target = ReopenTarget::new(a.clone(), &[a, b.clone()]);
        assert_eq!(target.find(&[b]), None, "{twin_serial:?}");
        let moved = drive("sg3", "port-9", "S1");
        assert_eq!(target.find(&[moved]), None, "{twin_serial:?}");
    }
}

// The twin may be plugged in after the open. Once both were seen, the one left alone is not
// taken either.
#[test]
fn a_twin_seen_while_waiting_is_remembered() {
    let a = drive("sg1", "port-1", "");
    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    let (x, y) = (drive("sg3", "port-2", ""), drive("sg4", "port-3", ""));
    assert_eq!(target.find(&[x.clone(), y]), None);
    assert_eq!(target.find(&[x]), None);
    assert_eq!(target.find(std::slice::from_ref(&a)), Some(a));
}

// A twin attached during the rip is listed when the fault is reported. The first drive then
// goes for good: the twin is the only match from then on, and is not taken, not even by a
// (cloned) serial number.
#[test]
fn a_twin_attached_before_the_fault_is_not_taken() {
    for serial in ["", "S1"] {
        let (a, b) = (
            drive("sg1", "port-1", serial),
            drive("sg2", "port-2", serial),
        );
        // The faulted drive may still be listed, or not.
        for at_fault in [vec![b.clone()], vec![a.clone(), b.clone()]] {
            let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
            target.note_present(Some(&at_fault));
            assert_eq!(target.find(std::slice::from_ref(&b)), None, "{serial:?}");
            let back = drive("sg3", "port-1", serial);
            assert_eq!(
                found_node(&mut target, &[b.clone(), back]),
                Some("sg3".into())
            );
        }
    }
}

// Alone at the fault, by a list that could be read, the drive is still known by its serial
// number elsewhere; a list that could not be read may have hidden a twin.
#[test]
fn an_unreadable_list_at_the_fault_may_hide_a_twin() {
    let a = drive("sg1", "port-1", "S1");
    let other = other_model(drive("sg2", "port-2", ""));
    let moved = drive("sg3", "port-9", "S1");
    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    target.note_present(Some(&[a.clone(), other]));
    assert_eq!(
        target.find(std::slice::from_ref(&moved)),
        Some(moved.clone())
    );

    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    target.note_present(None);
    assert_eq!(target.find(&[moved]), None);
    assert_eq!(target.find(std::slice::from_ref(&a)), Some(a.clone()));

    // A drive the system has no name for yet may be a twin too.
    let unnamed = SeenDrive {
        node: "sg4".into(),
        ..SeenDrive::default()
    };
    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    target.note_present(Some(&[unnamed]));
    assert_eq!(target.find(&[drive("sg3", "port-9", "S1")]), None);
}

// Where the system names an attachment for good, the drive that never left is known by it even
// among twins on a shared port; back under a new name it was away.
#[test]
fn a_drive_that_never_left_is_known_by_its_attachment() {
    let attached = |entry: &str| SeenDrive {
        entry: entry.into(),
        ..drive(entry, "port-1", "")
    };
    let (a, b) = (attached("ioreg:1"), attached("ioreg:2"));
    let mut target = ReopenTarget::new(a.clone(), &[a.clone(), b.clone()]);
    target.note_present(Some(&[a.clone(), b.clone()]));
    let found = target.find(&[b.clone(), a.clone()]).expect("still there");
    assert_eq!(found, a);
    assert!(!target.came_back(&found));
    assert_eq!(target.find(&[b]), None);

    // The name alone does not make another drive this one.
    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    assert_eq!(target.find(&[other_model(a.clone())]), None);

    let mut target = ReopenTarget::new(a.clone(), &[a]);
    let back = target.find(&[attached("ioreg:3")]).expect("on its port");
    assert!(target.came_back(&back));
}

#[test]
fn a_place_two_drives_share_is_no_place() {
    let (a, b) = (drive("sg1", "port-1", ""), drive("sg2", "port-1", ""));
    let mut target = ReopenTarget::new(a.clone(), &[a, b.clone()]);
    assert_eq!(target.find(&[b]), None);
}

// A drive the system named no vendor or model for is known by its place alone, and one that
// was not identified at all is never found.
#[test]
fn an_unidentified_drive_is_only_found_in_its_place() {
    let blank = |node: &str, place: &str| SeenDrive {
        node: node.into(),
        place: place.into(),
        ..SeenDrive::default()
    };
    let a = blank("sg1", "port-1");
    let mut target = ReopenTarget::new(a.clone(), std::slice::from_ref(&a));
    assert_eq!(target.find(std::slice::from_ref(&a)), Some(a));
    assert_eq!(target.find(&[blank("sg1", "port-2")]), None);

    let mut unknown = ReopenTarget::default();
    assert_eq!(unknown.find(&[blank("sg1", "")]), None);
    assert_eq!(unknown.find(&[drive("sg1", "port-1", "")]), None);
}

#[test]
fn a_reopened_drive_is_looked_for_where_it_moved_to() {
    let a = drive("sg1", "port-1", "S1");
    let mut target = ReopenTarget::new(a.clone(), &[a]);
    let moved = drive("sg3", "port-2", "S1");
    let found = target.find(std::slice::from_ref(&moved)).expect("found");
    target.moved_to(found);
    assert_eq!(target.node(), "sg3");
    assert_eq!(target.find(std::slice::from_ref(&moved)), Some(moved));
}

// ── The wait ───────────────────────────────────────────────────────────────

const LONG: Duration = Duration::from_secs(30);

#[test]
fn the_wait_ends_when_the_drive_is_back() {
    let (mut spent, mut tries) = (false, 0);
    let found = reopen_within(LONG, &mut spent, Some(&Halt::new()), |_| {
        tries += 1;
        Ok((tries == 3).then_some(tries))
    });
    assert_eq!(found.ok(), Some(Some(3)));
    assert!(!spent);
}

#[test]
fn the_wait_ends_with_its_budget_and_later_commands_try_once() {
    let halt = Halt::new();
    let (mut spent, mut tries) = (false, 0);
    let budget = Duration::from_millis(300);
    let t0 = Instant::now();
    let r = reopen_within(budget, &mut spent, Some(&halt), |left| {
        assert!(left <= budget);
        tries += 1;
        Ok(None::<()>)
    });
    assert!(matches!(r, Ok(None)), "{r:?}");
    assert!(t0.elapsed() >= budget);
    assert!(spent && tries >= 2, "{tries} tries");

    // The drive that returns after that is still found, by the next command.
    let mut tries = 0;
    let r = reopen_within(LONG, &mut spent, Some(&halt), |left| {
        assert!(left <= SPENT_ATTEMPT_LIMIT);
        tries += 1;
        Ok(Some(()))
    });
    assert!(matches!(r, Ok(Some(()))), "{r:?}");
    assert_eq!(tries, 1);
}

#[test]
fn without_a_token_there_is_one_attempt() {
    let (mut spent, mut tries) = (false, 0);
    let r = reopen_within(LONG, &mut spent, None, |_| {
        tries += 1;
        Ok(None::<()>)
    });
    assert!(matches!(r, Ok(None)), "{r:?}");
    assert_eq!(tries, 1);
    assert!(
        !spent,
        "it did not wait, so the next command with a token may"
    );
}

#[test]
fn a_stop_ends_the_wait_and_does_not_spend_it() {
    let halt = Halt::new();
    let (mut spent, mut tries) = (false, 0);
    let t0 = Instant::now();
    let r = reopen_within(LONG, &mut spent, Some(&halt), |_| {
        tries += 1;
        halt.cancel();
        Ok(None::<()>)
    });
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(tries, 1);
    assert!(!spent && t0.elapsed() < Duration::from_secs(10));

    let r = reopen_within(LONG, &mut spent, Some(&halt), |_| -> Result<Option<()>> {
        panic!("a cancelled wait makes no attempt")
    });
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
}

#[test]
fn the_wait_is_bounded_by_the_command_s_timeout_and_eight_seconds() {
    assert_eq!(reopen_budget(5_000), Duration::from_secs(5));
    assert_eq!(reopen_budget(60_000), REOPEN_BUDGET);
    // 0 is "no timeout given", which every backend reads as its default.
    assert_eq!(reopen_budget(0), REOPEN_BUDGET);
    assert_eq!(REOPEN_BUDGET, Duration::from_secs(8));
}

// Two bays on one port share a place, which names neither: a reopen must not bring it back.
#[test]
fn a_shared_place_stays_unknown_after_a_reopen() {
    let (mut a, mut b) = (drive("sg1", "port-1", ""), drive("sg2", "port-1", ""));
    a.entry = "1".into();
    b.entry = "2".into();
    let mut target = ReopenTarget::new(a.clone(), &[a.clone(), b.clone()]);
    assert_eq!(target.find(&[a.clone(), b.clone()]), Some(a.clone()));
    target.moved_to(a);
    assert_eq!(target.find(&[b]), None);
}
