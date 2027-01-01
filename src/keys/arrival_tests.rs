use super::*;

fn arrival(spans: Vec<(u32, u32, u64, usize)>) -> Arrival {
    Arrival {
        spans,
        pieces: Vec::new(),
        base: 0,
        segments: Vec::new(),
        cache: ProofCache::default(),
        format: ContentFormat::BdTs,
        stop: StopKind::Image,
        strikes: Mutex::new(Vec::new()),
    }
}

#[test]
fn a_span_holds_its_start_and_excludes_its_end() {
    let a = arrival(vec![(100, 200, 7, 0), (300, 310, 9, 1)]);
    assert_eq!(a.span_at(99), None);
    assert_eq!(a.span_at(100), Some((100, 200, 7, 0)));
    assert_eq!(a.span_at(199), Some((100, 200, 7, 0)));
    assert_eq!(a.span_at(200), None, "end is exclusive");
    assert_eq!(a.span_at(250), None, "between spans");
    assert_eq!(a.span_at(300), Some((300, 310, 9, 1)));
    assert_eq!(a.span_at(309), Some((300, 310, 9, 1)));
    assert_eq!(a.span_at(310), None);
    assert_eq!(arrival(Vec::new()).span_at(0), None);
}

#[test]
fn a_proof_covers_exactly_the_lbas_in_its_pieces() {
    let a = arrival(vec![(100, 200, 7, 0)]);
    assert!(a.covers(100));
    assert!(a.covers(199));
    assert!(!a.covers(99));
    assert!(!a.covers(200));
}

// A reader that began before another one proved the piece must not undo the proof.
#[test]
fn a_proof_never_goes_back_to_provisional() {
    let c = ProofCache::default();
    c.set(7, Proof::Proven(1));
    c.set(7, Proof::Provisional(0, 9));
    assert_eq!(c.get(7), Some(Proof::Proven(1)));
    c.set(8, Proof::Provisional(0, 9));
    c.set(8, Proof::Proven(0));
    assert_eq!(c.get(8), Some(Proof::Proven(0)));
}
