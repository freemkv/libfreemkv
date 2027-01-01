
#[test]
fn a_run_with_a_crib_of_each_hidden_vob_opens_both() {
    use super::tests::{A, B, C, sector};
    let at = PART_START + 50_000;
    let none = &mut DecryptKeys::None;
    let parts = [
        sector(&A, true),
        checkable(A, 4, 1),
        sector(&B, true),
        checkable(B, 4, 3),
    ];
    let mut buf: Vec<u8> = parts.iter().flat_map(|p| p.0.clone()).collect();
    let plain: Vec<u8> = parts.iter().flat_map(|p| p.1.clone()).collect();
    let mut css = hidden_vobs();
    css.decrypt(at, &mut buf, none).unwrap();
    assert!(buf == plain);
    assert_eq!(css.take_unopened(), 0);

    // A pack neither key opens comes first: the last pack still takes the key of the crib
    // before it.
    let bad = checkable(C, 2, 9).0[2048..].to_vec();
    let (a, b, last) = (sector(&A, true), sector(&B, true), sector(&B, false));
    let mut buf = [bad.clone(), a.0, b.0, last.0].concat();
    let mut css = hidden_vobs();
    css.decrypt(at, &mut buf, none).unwrap();
    assert!(buf == [bad, a.1, b.1, last.1].concat());
    assert_eq!(css.take_unopened(), 1);
}

#[test]
fn a_key_is_not_carried_past_a_pack_it_fails() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    let (mut first, _) = sector(&A, true);
    css.decrypt(at, &mut first, &mut DecryptKeys::None).unwrap();
    let a = checkable(A, 4, 1);
    // An audio pack: one check, which A fails and which alone does not prove B.
    let audio = checkable(B, 2, 3).0[2048..].to_vec();
    let rest = [audio, sector(&B, false).0].concat();
    let mut buf = [a.0, rest.clone()].concat();
    css.decrypt_scanning(at + 1, &mut buf, &mut DecryptKeys::None, &mut |_| met(B, 5_000))
        .unwrap();
    assert!(buf == [a.1, rest].concat());
    assert_eq!(css.take_unopened(), 2);
}

#[test]
fn a_run_read_backwards_keeps_the_key_behind_it() {
    use super::tests::{A, B, sector};
    let at = PART_START + 50_000;
    let mut css = hidden_vobs();
    for (lba, key) in [(at + 1, B), (at, A)] {
        let (mut buf, plain) = sector(&key, true);
        css.decrypt(lba, &mut buf, &mut DecryptKeys::None).unwrap();
        assert!(buf == plain);
    }
    for (lba, key) in [(at + 2, B), (at, A)] {
        let (mut buf, plain) = sector(&key, false);
        css.decrypt(lba, &mut buf, &mut DecryptKeys::None).unwrap();
        assert!(buf == plain, "sector {lba}");
    }
}
