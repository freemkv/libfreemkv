use super::*;

/// A zeroed sample. Each test sets only the fields its percentage reads, so
/// a failure names the field that mattered rather than drowning in a
/// thirteen-field literal.
fn sample() -> PassProgress {
    PassProgress {
        kind: PassKind::Sweep,
        work_done: 0,
        work_total: 0,
        bytes_good_total: 0,
        bytes_unreadable_total: 0,
        bytes_pending_total: 0,
        bytes_retryable_total: 0,
        bytes_total_disc: 0,
        disc_duration_secs: None,
        bytes_bad_in_main_title: 0,
        main_title_duration_secs: None,
        main_title_size_bytes: None,
        located: LocatedProgress::default(),
    }
}

// Pins the exact arithmetic (`done / total * 100`, not `done * total / 100`
// or `done / total + 100` — all "look like" a percentage).
#[test]
fn work_pct_is_done_over_total_scaled_to_a_hundred() {
    let p = PassProgress {
        work_done: 250,
        work_total: 1000,
        ..sample()
    };
    assert_eq!(p.work_pct(), 25.0);
}

/// Zero total is the divide-by-zero guard, and it must report COMPLETE, not
/// zero: a pass with no work to do has finished all of it. A UI that read
/// 0% here would sit at "0%" forever on an empty pass.
#[test]
fn work_pct_with_no_work_reports_complete() {
    assert_eq!(sample().work_pct(), 100.0);
}

/// The guard must fire on `total == 0` ONLY. With work present the real
/// arithmetic has to run — a guard inverted to `!=` would short-circuit
/// every real pass to 100% and divide by zero on the empty one.
#[test]
fn work_pct_guard_fires_only_on_zero_total() {
    let p = PassProgress {
        work_done: 1,
        work_total: 4,
        ..sample()
    };
    assert_eq!(p.work_pct(), 25.0, "a non-empty pass must not report 100%");
}

/// A transient overshoot clamps rather than reporting above 100%. Sector
/// counts briefly exceed the total when a pass re-reads, and a progress bar
/// fed 137% renders past its own end.
#[test]
fn work_pct_clamps_an_overshoot_to_a_hundred() {
    let p = PassProgress {
        work_done: 1370,
        work_total: 1000,
        ..sample()
    };
    assert_eq!(p.work_pct(), 100.0);
}
