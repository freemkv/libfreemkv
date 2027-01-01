use super::*;
use DiscPresence::{Absent, Present, Settling};

const SECS: fn(u64) -> Duration = Duration::from_secs;

fn names() -> Vec<String> {
    vec!["ioreg:1".into(), "disk4".into()]
}

fn held(disc: bool, t0: Instant) -> HoldMark {
    let mut mark = HoldMark::new();
    mark.take(names(), disc, t0);
    mark
}

#[test]
fn a_held_or_just_released_disc_is_not_absent() {
    let t0 = Instant::now();
    let mut mark = held(true, t0);
    assert_eq!(mark.answer("disk4", Absent, t0), Settling);
    assert_eq!(mark.answer("ioreg:1", Absent, t0), Settling);
    mark.release(t0);
    assert_eq!(mark.answer("disk4", Absent, t0 + SECS(1)), Settling);
    assert_eq!(mark.answer("disk4", Absent, t0 + SECS(10)), Absent);
}

#[test]
fn a_disc_that_was_taken_out_is_absent_at_once() {
    let t0 = Instant::now();
    let mut mark = held(true, t0);
    mark.release(t0);
    assert_eq!(mark.answer("disk4", Present, t0), Present);
    assert_eq!(mark.answer("disk4", Absent, t0), Absent);

    let mut mark = held(true, t0);
    mark.eject();
    mark.release(t0);
    assert_eq!(mark.answer("disk4", Absent, t0), Absent);
}

#[test]
fn an_empty_or_another_drive_is_answered_as_seen() {
    let t0 = Instant::now();
    let mut mark = held(false, t0);
    mark.release(t0);
    assert_eq!(mark.answer("disk4", Absent, t0), Absent);
    assert_eq!(held(true, t0).answer("ioreg:2", Absent, t0), Absent);
}

#[test]
fn a_reopened_drive_is_held_again() {
    let t0 = Instant::now();
    let mut mark = held(true, t0);
    mark.release(t0);
    mark.retake("ioreg:7");
    assert_eq!(mark.answer("ioreg:7", Absent, t0 + SECS(60)), Settling);
    mark.release(t0 + SECS(60));
    assert_eq!(mark.answer("ioreg:7", Absent, t0 + SECS(61)), Settling);

    // Opened again right after the release, when the system shows no disc yet.
    let mut mark = held(true, t0);
    mark.release(t0);
    mark.take(names(), false, t0 + SECS(1));
    assert_eq!(mark.answer("disk4", Absent, t0 + SECS(1)), Settling);
}
