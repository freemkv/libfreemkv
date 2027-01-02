use super::*;

#[test]
fn counts_kept_and_dropped() {
    let mut t = DropTally::new("test");
    t.record_kept();
    t.record_drop(0, 1000, 512, "bad");
    t.record_kept();
    assert_eq!(t.dropped_frames(), 1);
    assert_eq!(t.dropped_duration_ns(), 1000);
    assert!(!t.is_poisoned());
}

#[test]
fn a_negative_duration_is_counted_as_zero_lost_time() {
    let mut t = DropTally::new("test");
    t.record_drop(0, -5_000, 512, "bad");
    t.record_collateral_drop(0, -1, 512, "resync-forward");
    assert_eq!(t.dropped_frames(), 2);
    assert_eq!(t.dropped_duration_ns(), 0);
}

#[test]
fn poisons_after_min_aus_over_half_dropped() {
    let mut t = DropTally::new("test");
    // 199 AUs, all dropped: below the min-AU gate, must NOT poison yet.
    for _ in 0..199 {
        t.record_drop(0, 1000, 512, "bad");
    }
    assert!(!t.is_poisoned(), "below the 200-AU minimum, no verdict");
    // The 200th drop reaches the minimum with >50% dropped → poison.
    t.record_drop(0, 1000, 512, "bad");
    assert!(t.is_poisoned());
}

// Puts the kept count on the critical path: losing it would silently discard a healthy track.
#[test]
fn interleaved_keeps_are_in_the_poison_denominator() {
    let mut t = DropTally::new("test");
    // 2 kept per 1 dropped, well past the minimum-AU gate: a third of the
    // track is undecodable, which is bad but nowhere near the >50% threshold.
    for _ in 0..(TRACK_VERDICT_MIN_AUS * 3) {
        t.record_kept();
        t.record_kept();
        t.record_drop(0, 1000, 512, "bad");
        assert!(
            !t.is_poisoned(),
            "33% dropped must never poison, at any point in the run"
        );
    }
    assert_eq!(t.dropped_frames(), TRACK_VERDICT_MIN_AUS * 3);
}

/// Most AUs are dropped but only a minority are VERIFIED undecodable, so the track
/// survives. The collateral drops come first, so gating on the raw count would poison it.
#[test]
fn a_verified_minority_amid_a_dropped_majority_does_not_poison() {
    let mut t = DropTally::new("test");
    let kept = TRACK_VERDICT_MIN_AUS; // 200 good
    let collateral = TRACK_VERDICT_MIN_AUS * 4; // 800 collateral-bad
    let verified = TRACK_VERDICT_MIN_AUS / 2; // 100 verified-bad
    for _ in 0..kept {
        t.record_kept();
    }
    for _ in 0..collateral {
        t.record_collateral_drop(0, 1000, 512, "resync-forward");
    }
    for _ in 0..verified {
        t.record_drop(0, 1000, 512, "crc");
        assert!(
            !t.is_poisoned(),
            "verified drops are a minority — the dropped majority must not poison"
        );
    }
    let total = kept + collateral + verified;
    assert!(
        t.dropped_frames() > total / 2,
        "a majority of AUs were dropped ({} of {total})",
        t.dropped_frames()
    );
    assert!(
        !t.is_poisoned(),
        "poison keys on the verified minority, not the dropped majority"
    );
}

#[test]
fn exactly_half_bad_is_not_poisoned() {
    let mut t = DropTally::new("test");
    for _ in 0..TRACK_VERDICT_MIN_AUS / 2 {
        t.record_kept();
        t.record_drop(0, 1000, 512, "bad");
    }
    assert!(!t.is_poisoned());
    t.record_drop(0, 1000, 512, "bad");
    assert!(t.is_poisoned());
}
