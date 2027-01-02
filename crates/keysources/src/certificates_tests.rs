use super::*;
use crate::test_fixtures::log_of;
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};

fn cert(mark: u8) -> HostCert {
    HostCert {
        private_key: [mark; 20],
        certificate: vec![mark; 92],
        private_key_v2: None,
        certificate_v2: None,
    }
}

type List = Result<Vec<HostCert>, Error>;

// The mark of each certificate in the next list.
fn next<I: Iterator<Item = List>>(
    supply: &mut Certificates<'_, I>,
) -> Result<Option<Vec<u8>>, SupplyStopped> {
    let certs = supply.next_source()?;
    Ok(certs.map(|certs| certs.iter().map(|c| c.private_key[0]).collect()))
}

#[test]
fn a_list_is_made_when_it_is_asked_for_and_a_failed_one_is_empty() {
    let asked = Cell::new(0);
    let lists: [List; 3] = [
        Ok(vec![cert(1), cert(2)]),
        Err(Error::KeyServiceTls),
        Ok(vec![cert(3)]),
    ];
    let lists = lists.into_iter().inspect(|_| asked.set(asked.get() + 1));
    let mut supply = Certificates::new(&[], lists, None);
    assert_eq!(asked.get(), 0);
    assert_eq!(next(&mut supply), Ok(Some(vec![1, 2])));
    assert_eq!(asked.get(), 1);
    let log = log_of(|| assert_eq!(next(&mut supply), Ok(Some(Vec::new()))));
    assert!(log.contains("no secure connection"), "{log}");
    assert_eq!(next(&mut supply), Ok(Some(vec![3])));
    assert_eq!(next(&mut supply), Ok(None));
}

#[test]
fn a_stop_ends_the_supply() {
    let halted: [List; 1] = [Err(Error::Halted)];
    let mut supply = Certificates::new(&[], halted.into_iter(), None);
    assert_eq!(next(&mut supply), Err(SupplyStopped), "said by the place");

    let halt = Halt::new(AtomicBool::new(false));
    let asked = Cell::new(0);
    // A place that is stopped while it is asked, and does not say so.
    let lists = std::iter::repeat_with(|| {
        asked.set(asked.get() + 1);
        halt.store(true, Ordering::Release);
        Ok(vec![cert(1)])
    });
    let mut supply = Certificates::new(&[], lists, Some(&halt));
    for _ in 0..2 {
        assert_eq!(next(&mut supply), Err(SupplyStopped));
    }
    assert_eq!(asked.get(), 1, "no place is asked after a Stop");
}

#[test]
fn the_mkb_of_the_disc_tells_which_hosts_are_revoked() {
    // Record 0x21: one block of one entry (range 0, host 5), and its signature.
    let mut mkb = vec![0x21, 0, 0, 60, 0, 0, 0, 1, 0, 0, 0, 1];
    mkb.extend([0, 0, 0, 0, 0, 0, 0, 5]);
    mkb.extend([0; 40]);
    for (mkb, host, revoked) in [
        (&mkb[..], 5, true),
        (&mkb[..], 6, false),
        (&[][..], 5, false),
    ] {
        let supply = Certificates::new(mkb, std::iter::empty(), None);
        assert_eq!(supply.is_revoked(&[0, 0, 0, 0, 0, host]), revoked);
    }
}
