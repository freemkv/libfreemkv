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

// `disk4` goes to the next disc once the first drive is held, so B's open shows that name too.
#[test]
fn a_drive_let_go_before_another_was_opened_is_not_absent() {
    let t0 = Instant::now();
    let mut mark = held(true, t0);
    mark.release(t0);
    mark.take(vec!["ioreg:2".into(), "disk4".into()], false, t0);
    assert_eq!(mark.answer("ioreg:1", Absent, t0 + SECS(1)), Settling);
    assert_eq!(mark.answer("ioreg:1", Absent, t0 + SECS(10)), Absent);
    assert_eq!(mark.answer("ioreg:2", Absent, t0), Absent);
    // The name is B's now.
    assert_eq!(mark.answer("disk4", Absent, t0), Absent);
}

#[test]
fn a_disc_the_drive_answered_for_counts() {
    let t0 = Instant::now();
    let mut mark = held(false, t0);
    mark.note_disc();
    mark.release(t0);
    assert_eq!(mark.answer("disk4", Absent, t0), Settling);
}

#[test]
fn a_drive_of_ours_is_known_by_every_name() {
    let t0 = Instant::now();
    let mut mark = held(true, t0);
    mark.release(t0);
    mark.take(vec!["ioreg:2".into(), "disk5".into()], false, t0);
    assert_eq!(mark.names_with("disk5"), ["ioreg:2", "disk5"]);
    assert_eq!(mark.names_with("ioreg:1"), names());
    assert!(mark.names_with("disk9").is_empty());
}

#[test]
fn a_failed_open_keeps_what_was_seen_meanwhile() {
    let t0 = Instant::now();
    let mut mark = HoldMark::new();
    mark.take(vec!["ioreg:8".into()], true, t0);
    mark.release(t0);
    mark.take(vec!["ioreg:7".into()], false, t0);
    let before = mark.clone();
    mark.retake("ioreg:7");
    mark.answer("ioreg:8", Present, t0);
    mark.put_back(before);
    assert_eq!(mark.answer("ioreg:8", Absent, t0), Absent);
}

#[test]
fn only_the_drive_held_now_is_held() {
    let t0 = Instant::now();
    let mut mark = held(true, t0);
    assert!(mark.holds("disk4") && mark.holds("ioreg:1") && !mark.holds("disk9"));
    mark.release(t0);
    assert!(!mark.holds("disk4"));
}
