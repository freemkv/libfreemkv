use super::Heartbeat;
use std::time::Duration;

/// A fresh heartbeat does not beat on the first tick — the interval has not
/// elapsed — so a fast loop is not spammed.
#[test]
fn first_tick_does_not_beat() {
    let mut hb = Heartbeat::with_interval("test", Duration::from_secs(60));
    assert!(!hb.tick(0, 100));
    assert!(!hb.tick(50, 100));
}

/// Once the interval elapses, exactly one beat fires, then the throttle
/// resets.
#[test]
fn beats_once_per_interval() {
    let mut hb = Heartbeat::with_interval("test", Duration::from_secs(1));
    assert!(!hb.tick(1, 100));
    std::thread::sleep(Duration::from_millis(1100));
    assert!(hb.tick(2, 100), "should beat after interval elapsed");
    // Immediately after, throttle suppresses the next.
    assert!(!hb.tick(3, 100));
}
