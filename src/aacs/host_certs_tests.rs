use super::*;

#[test]
fn a_stop_is_reported_with_no_key_source() {
    let halt = Halt::new();
    halt.cancel();
    let opts = crate::disc::ScanOptions::default();
    let r = collect_host_certs_with_halt(&opts, None, Some(&halt));
    assert!(matches!(r, Err(Error::Halted)));
}
