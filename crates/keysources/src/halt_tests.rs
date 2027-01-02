use super::*;
use std::sync::mpsc::channel;

#[test]
fn a_wait_ends_with_an_item_a_lost_sender_or_the_flag() {
    let halt = AtomicBool::new(false);
    let (tx, rx) = channel();
    tx.send(7).unwrap();
    assert_eq!(recv(&halt, &rx), Ok(Some(7)));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(3 * WAIT_SLICE);
            halt.store(true, Ordering::Release);
        });
        assert_eq!(recv(&halt, &rx), Err(Error::Halted));
    });
    // A set flag comes before what is there.
    tx.send(8).unwrap();
    assert_eq!(recv(&halt, &rx), Err(Error::Halted));
    halt.store(false, Ordering::Release);
    drop(tx);
    assert_eq!(recv(&halt, &rx), Ok(Some(8)));
    assert_eq!(recv(&halt, &rx), Ok(None));
}
