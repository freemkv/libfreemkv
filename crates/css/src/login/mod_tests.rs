use super::*;

// What the log call at the start of `src` takes: its code, and what its texts print with `{}`.
fn logged(src: &str) -> String {
    let (mut depth, mut text, mut printed, mut out) = (0, false, false, String::new());
    let mut chars = src.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' if text => {
                chars.next();
            }
            '"' => text = !text,
            _ if text => {
                printed = c == '{' || (printed && c != '}');
                if printed {
                    out.push(c);
                }
                continue;
            }
            '(' => depth += 1,
            ')' if depth == 1 => break,
            ')' => depth -= 1,
            _ => {
                out.push(c);
                continue;
            }
        }
        out.push(' ');
    }
    out
}

// The log calls in `src` that name a key: as a field, in a value, by shorthand or in a text.
fn logs_of_a_key(src: &str) -> Vec<String> {
    const KEYS: [&str; 11] = [
        "title_key",
        "disc_key",
        "unit_key",
        "vuk",
        "player_key",
        "bus_key",
        "read_data_key",
        "media_key",
        "processing_key",
        "host_key",
        "private_key",
    ];
    let calls = ["error", "warn", "info", "debug", "trace"].map(|level| format!("{level}!("));
    let calls = calls.iter().flat_map(|call| src.match_indices(call));
    calls
        .map(|(at, _)| logged(&src[at..]).replace(".is_some ", "_is_there "))
        .filter(|call| {
            let mut words = call.split(|c: char| !c.is_alphanumeric() && c != '_');
            words.any(|word| KEYS.contains(&word))
        })
        .collect()
}

// SECURITY: no log call of the workspace may print a key.
#[test]
fn no_key_bytes_in_instrumentation() {
    use std::path::Path;

    for args in [
        "?title_key",
        "target: \"css\",\n    key = %hex(&self.bus_key),\n    \"(opened\"",
        "\"key {title_key:02x?}\"",
        "read_data_key = ?read_data_key",
    ] {
        let src = format!("fn f() {{ tracing::{}!({args}); }}", "warn");
        assert_eq!(logs_of_a_key(&src).len(), 1, "{src}");
    }
    let args = "title_key_id = 1, has = bus_key.is_some(), \"no title_key\"";
    let harmless = format!("{}!({args}); bus_key", "warn");
    assert!(logs_of_a_key(&harmless).is_empty());

    fn scan(dir: &Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                scan(&path, found);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let logs = logs_of_a_key(&std::fs::read_to_string(&path).unwrap());
                found.extend(logs.iter().map(|l| format!("{}: {l}", path.display())));
            }
        }
    }
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut found = Vec::new();
    for dir in ["aacs/src", "css/src", "../src"] {
        assert!(crates.join(dir).is_dir(), "{dir} is gone");
    }
    scan(crates, &mut found);
    scan(&crates.join("../src"), &mut found);
    assert!(found.is_empty(), "keys are logged:\n{}", found.join("\n"));
}

#[test]
fn crypt_key_varies_by_variant() {
    let challenge: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    assert_ne!(crypt_key(0, 0, &challenge), crypt_key(0, 1, &challenge));
}

#[test]
fn crypt_key_varies_by_type() {
    let challenge: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    assert_ne!(crypt_key(0, 5, &challenge), crypt_key(1, 5, &challenge));
}

// ── CSS constant-table integrity ───────────────────────────────────────

// Each PERM_CHALLENGE row must be a permutation of indices 0..10; a
// non-permutation would drop/duplicate bytes.
#[test]
fn perm_challenge_rows_are_permutations() {
    for (row, perm) in PERM_CHALLENGE.iter().enumerate() {
        let mut seen = [false; 10];
        for &idx in perm.iter() {
            assert!(idx < 10, "PERM_CHALLENGE[{row}] index {idx} out of range");
            assert!(!seen[idx], "PERM_CHALLENGE[{row}] duplicates index {idx}");
            seen[idx] = true;
        }
        assert!(
            seen.iter().all(|&b| b),
            "PERM_CHALLENGE[{row}] misses an index"
        );
    }
}

// Each PERM_VARIANT row must map the 32 variants to 32 distinct 5-bit
// values; a collision would make two variants indistinguishable.
#[test]
fn perm_variant_rows_are_permutations_of_0_31() {
    for (row, perm) in PERM_VARIANT.iter().enumerate() {
        let mut seen = [false; 32];
        for &v in perm.iter() {
            let v = v as usize;
            assert!(v < 32, "PERM_VARIANT[{row}] value {v} out of 0..32");
            assert!(!seen[v], "PERM_VARIANT[{row}] duplicates {v}");
            seen[v] = true;
        }
        assert!(
            seen.iter().all(|&b| b),
            "PERM_VARIANT[{row}] misses a value"
        );
    }
}

// ── crypt_key behaviour ────────────────────────────────────────────────

// crypt_key's result must depend on every challenge byte: flipping any
// single byte must change the output.
#[test]
fn crypt_key_depends_on_every_challenge_byte() {
    let base: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let base_out = crypt_key(0, 5, &base);
    for i in 0..10 {
        let mut c = base;
        c[i] ^= 0x55;
        assert_ne!(
            crypt_key(0, 5, &c),
            base_out,
            "flipping challenge byte {i} did not change the bus-key derivation"
        );
    }
}

// crypt_key(0, v, ..) must be distinct for each of the 32 variants:
// bus-auth brute-forces the variant by matching against key1, so a
// collision could select the wrong one.
#[test]
fn crypt_key_type0_distinct_per_variant() {
    let challenge: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let mut outs = Vec::new();
    for v in 0..32u8 {
        let k = crypt_key(0, v, &challenge);
        assert!(
            !outs.contains(&k),
            "variant {v} collides with an earlier variant"
        );
        outs.push(k);
    }
}

// crypt_key's `key_type < 3` assert! (not debug_assert!) must fire in
// every profile; `expected` rejects the index-OOB panic that would follow.
#[test]
#[should_panic(expected = "crypt_key: key_type out of range")]
fn crypt_key_rejects_out_of_range_key_type() {
    let challenge: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let _ = crypt_key(3, 0, &challenge);
}

// crypt_key's `variant < 32` assert! must fire in every profile, not
// the VARIANTS/PERM_VARIANT index-OOB panic that would follow it.
#[test]
#[should_panic(expected = "crypt_key: variant out of range")]
fn crypt_key_rejects_out_of_range_variant() {
    let challenge: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let _ = crypt_key(0, 32, &challenge);
}

// ── SCSI CDB builders (MMC REPORT KEY / SEND KEY layout) ───────────────

// report_key_cdb encodes a 12-byte MMC REPORT KEY (opcode 0xA4) CDB:
// byte 0=0xA4, bytes 8-9=big-endian len, byte 10=(AGID<<6)|(format&0x3F).
#[test]
fn report_key_cdb_matches_mmc_layout() {
    let cdb = report_key_cdb(0b10, 0x04, 0x010C); // AGID=2, format=0x04, len=268
    assert_eq!(cdb[0], 0xA4, "REPORT KEY opcode");
    assert_eq!(cdb[8], 0x01, "alloc_len high byte (big-endian)");
    assert_eq!(cdb[9], 0x0C, "alloc_len low byte");
    assert_eq!(
        cdb[10],
        (0b10 << 6) | 0x04,
        "AGID in bits 6-7, format in bits 0-5"
    );
    // Every other byte must be zero.
    for (i, &b) in cdb.iter().enumerate() {
        if ![0, 8, 9, 10].contains(&i) {
            assert_eq!(b, 0, "CDB byte {i} must be zero");
        }
    }
    assert_eq!(cdb.len(), 12, "REPORT KEY is a 12-byte CDB");
}

// The key-format field is masked to 6 bits so a format with high bits
// set (e.g. 0xFF) cannot corrupt the AGID bits of byte 10.
#[test]
fn report_key_cdb_masks_format_to_6_bits() {
    let cdb = report_key_cdb(0, 0xFF, 8);
    assert_eq!(cdb[10], 0x3F, "format masked to 6 bits, AGID stays 0");
}

// send_key_cdb encodes a 12-byte MMC SEND KEY (opcode 0xA3) CDB with the
// parameter-list length at bytes 8-9 (big-endian) and AGID/format at
// byte 10.
#[test]
fn send_key_cdb_matches_mmc_layout() {
    let cdb = send_key_cdb(0b11, 0x03, 0x000C); // AGID=3, format=3, param_len=12
    assert_eq!(cdb[0], 0xA3, "SEND KEY opcode");
    assert_eq!(cdb[8], 0x00, "param_len high byte");
    assert_eq!(cdb[9], 0x0C, "param_len low byte");
    assert_eq!(
        cdb[10],
        (0b11 << 6) | 0x03,
        "AGID bits 6-7, format bits 0-5"
    );
    assert_eq!(cdb.len(), 12);
}

// Allocation length > 255 must split across bytes 8 (high) and 9 (low)
// as a 16-bit big-endian field, e.g. 0x0804 (the disc-key block size).
#[test]
fn report_key_cdb_alloc_len_is_16bit_big_endian() {
    let cdb = report_key_cdb(0, 0x00, 0x0804);
    assert_eq!(cdb[8], 0x08, "high byte of 2052-byte transfer");
    assert_eq!(cdb[9], 0x04, "low byte of 2052-byte transfer");
}

// Defense in depth: whatever the caller thinks is mounted, the login asks
// GET CONFIGURATION; a BD profile must decline with no CSS CDB issued.
#[test]
fn the_login_self_guards_against_non_dvd() {
    /// Reports a BD-ROM profile (0x0040) to GET CONFIGURATION and counts any
    /// other CDB (i.e. CSS bus-auth activity).
    struct BdTransport {
        non_config_cdbs: usize,
    }
    impl ScsiTransport for BdTransport {
        fn execute(
            &mut self,
            cdb: &[u8],
            _dir: DataDirection,
            data: &mut [u8],
            _timeout_ms: u32,
        ) -> scsi::Result<ScsiResult> {
            if cdb[0] == scsi::SCSI_GET_CONFIGURATION {
                if data.len() >= 8 {
                    data[6] = 0x00;
                    data[7] = 0x40; // BD-ROM current profile
                }
                return Ok(ScsiResult {
                    status: 0,
                    bytes_transferred: 8,
                    sense: [0u8; 32],
                });
            }
            self.non_config_cdbs += 1;
            Ok(ScsiResult {
                status: 0,
                bytes_transferred: 0,
                sense: [0u8; 32],
            })
        }
    }

    let mut t = BdTransport { non_config_cdbs: 0 };
    let r = unlock(&mut t);
    assert!(
        !r.expect("BD profile declines, not a hard error"),
        "a BD-profile drive must be refused"
    );
    assert_eq!(
        t.non_config_cdbs, 0,
        "no CSS CDB may be issued at a non-DVD drive"
    );
}
// ── Transport-contract tests ────────────────────────────────────────────

use scsi::mock::{MockTransport, Reply};

// Defect-7 regression: a transport fault on the first probe command
// must abort as Transport, not fall through to NotApplicable (which
// let the consumer keep probing a dead bus).
#[test]
fn transport_fault_probing_for_a_dvd_aborts() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let r = unlock(&mut t);
    assert!(r.unwrap_err().is_transport_failure());
    assert_eq!(
        t.calls(),
        1,
        "must abort on the first command, not probe on"
    );
}

/// A drive that REFUSES GET CONFIGURATION (CHECK CONDITION, delivered as
/// `Ok` per the contract) is inconclusive, not a dead bus → decline. Guards
/// against over-correcting defect 7 into "any probe failure aborts the rip".
#[test]
fn check_condition_probing_for_a_dvd_declines() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let r = unlock(&mut t);
    assert!(!r.expect("inconclusive probe declines"));
}

// A transport that hands the same refusal over as an error: the disc is declined too.
#[test]
fn a_refused_dvd_probe_that_comes_as_an_error_declines() {
    struct Refusing;
    impl ScsiTransport for Refusing {
        fn execute(
            &mut self,
            _: &[u8],
            _: DataDirection,
            _: &mut [u8],
            _: u32,
        ) -> scsi::Result<scsi::ScsiResult> {
            let mut sense = [0; 32];
            sense[2] = 0x05;
            Err(scsi::ScsiError {
                status: 0x02,
                sense: Some(sense),
            })
        }
    }
    assert!(!unlock(&mut Refusing).expect("no dead bus"));
}

// Defect-2 regression: a DVD is mounted, then the bus dies mid
// bus-auth — must abort as Transport, not collapse to CssAuthFailed /
// NotApplicable.
#[test]
fn transport_fault_during_bus_auth_aborts() {
    // GET CONFIGURATION reports a DVD-ROM profile (0x0010), then the bus dies.
    let mut config = vec![0u8; 8];
    config[6] = 0x00;
    config[7] = 0x10;
    let mut t = MockTransport::scripted(vec![Reply::good(config)], Reply::TransportFault);
    let r = unlock(&mut t);
    assert!(r.unwrap_err().is_transport_failure());
}

/// The same shape with the drive REFUSING the bus-auth commands: a CSS
/// auth failure is a fall-through, not an abort.
#[test]
fn drive_refusing_bus_auth_is_not_applicable() {
    let mut config = vec![0u8; 8];
    config[7] = 0x10;
    let mut t = MockTransport::scripted(vec![Reply::good(config)], Reply::illegal_request());
    let r = unlock(&mut t);
    assert!(!r.expect("a refused bus-auth declines"));
}

// A CHECK CONDITION on AGID allocation must not let the handshake carry
// on off the caller's own zero-filled buffer; catches a dropped
// `status` check in `css_scsi`.
#[test]
fn agid_allocation_check_condition_fails_the_auth() {
    // 4 AGID invalidations are best-effort; the 5th command is the alloc.
    let mut t = MockTransport::scripted(
        vec![
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
        ],
        Reply::illegal_request(),
    );
    let e = establish_authenticated_session(&mut t).expect_err("refused alloc");
    assert!(matches!(e, Error::CssAuthFailed));
}

// Defect 18: an AGID lost to a failed challenge must be RELEASED
// (REPORT KEY format 0x3F), not abandoned, even though a drive's four
// AGIDs self-heal on the next session's invalidation pass.
#[test]
fn a_failed_handshake_releases_the_agid_it_allocated() {
    let mut t = MockTransport::scripted(
        vec![
            Reply::good(vec![0u8; 8]), // 4 × AGID invalidate
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]), // AGID allocated
        ],
        Reply::illegal_request(), // every challenge step is refused
    );
    establish_authenticated_session(&mut t).expect_err("refused challenge");
    let last = t.cdbs.last().expect("commands were issued");
    assert_eq!(last[0], scsi::SCSI_REPORT_KEY);
    assert_eq!(last[10] & 0x3F, 0x3F, "AGID released on the failure path");
}

/// A short AGID-allocation response is equally unusable — the AGID would be
/// read out of bytes the drive never sent.
#[test]
fn short_agid_allocation_fails_the_auth() {
    let mut t = MockTransport::scripted(
        vec![
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
            Reply::good(vec![0u8; 8]),
        ],
        Reply::short(vec![0u8; 8], 3),
    );
    let e = establish_authenticated_session(&mut t).expect_err("short alloc");
    assert!(matches!(e, Error::CssAuthFailed));
}

// ── authenticate_with_agid step failures ────────────────────────────────

/// The drive refuses the host-challenge SEND KEY (step 1) — the very first
/// command `authenticate_with_agid` issues.
#[test]
fn host_challenge_send_failure_fails_the_auth() {
    let mut t = MockTransport::scripted(vec![Reply::illegal_request()], Reply::illegal_request());
    let e = authenticate_with_agid(&mut t, 0).expect_err("refused host challenge");
    assert!(matches!(e, Error::CssAuthFailed));
    assert_eq!(t.calls(), 1, "must not proceed past the first refused step");
}

/// The host challenge SEND KEY succeeds but the Key1 REPORT KEY (step 2) is
/// refused.
#[test]
fn key1_report_failure_fails_the_auth() {
    let mut t = MockTransport::scripted(
        vec![Reply::good(vec![]), Reply::illegal_request()],
        Reply::illegal_request(),
    );
    let e = authenticate_with_agid(&mut t, 0).expect_err("refused Key1 report");
    assert!(matches!(e, Error::CssAuthFailed));
    assert_eq!(t.calls(), 2);
}

/// Both SCSI steps succeed but the drive's Key1 does not match any of the
/// 32 CryptKey variants for the (randomly generated) host challenge — the
/// brute-force loop exhausts and `variant.ok_or(CssAuthFailed)` fires.
#[test]
fn key1_matching_no_variant_fails_the_auth() {
    let mut t = MockTransport::scripted(
        vec![Reply::good(vec![]), Reply::good(vec![0xABu8; 12])],
        Reply::illegal_request(),
    );
    let e = authenticate_with_agid(&mut t, 0).expect_err("no variant matches");
    assert!(matches!(e, Error::CssAuthFailed));
    assert_eq!(
        t.calls(),
        2,
        "the brute-force loop issues no further SCSI commands"
    );
}

// Host challenge + Key1 succeed but the drive-challenge REPORT KEY
// (step 3) is refused; distinct from the step-2 and step-4 failure
// tests, each pinning a different `css_scsi` call site's `?`.
#[test]
fn drive_challenge_report_failure_fails_the_auth() {
    struct FailAtDriveChallenge(FakeDvdDrive);
    impl ScsiTransport for FailAtDriveChallenge {
        fn execute(
            &mut self,
            cdb: &[u8],
            dir: DataDirection,
            data: &mut [u8],
            timeout_ms: u32,
        ) -> scsi::Result<scsi::ScsiResult> {
            if cdb[0] == scsi::SCSI_REPORT_KEY && cdb[10] & 0x3F == 0x01 {
                return Ok(scsi::ScsiResult {
                    status: 0x02,
                    bytes_transferred: 0,
                    sense: [0u8; 32],
                });
            }
            self.0.execute(cdb, dir, data, timeout_ms)
        }
    }
    let mut t = FailAtDriveChallenge(FakeDvdDrive {
        variant: 4,
        host_challenge: [0u8; 10],
    });
    let e = authenticate_with_agid(&mut t, 0).expect_err("refused drive challenge");
    assert!(matches!(e, Error::CssAuthFailed));
}

/// Host challenge, Key1, and the drive challenge all succeed, but the
/// Key2 SEND KEY (step 4, the last command in the handshake) is refused.
#[test]
fn key2_send_failure_fails_the_auth() {
    struct FailAtKey2Send(FakeDvdDrive);
    impl ScsiTransport for FailAtKey2Send {
        fn execute(
            &mut self,
            cdb: &[u8],
            dir: DataDirection,
            data: &mut [u8],
            timeout_ms: u32,
        ) -> scsi::Result<scsi::ScsiResult> {
            if cdb[0] == scsi::SCSI_SEND_KEY && cdb[10] & 0x3F == 0x03 {
                return Ok(scsi::ScsiResult {
                    status: 0x02,
                    bytes_transferred: 0,
                    sense: [0u8; 32],
                });
            }
            self.0.execute(cdb, dir, data, timeout_ms)
        }
    }
    let mut t = FailAtKey2Send(FakeDvdDrive {
        variant: 4,
        host_challenge: [0u8; 10],
    });
    let e = authenticate_with_agid(&mut t, 0).expect_err("refused Key2 send");
    assert!(matches!(e, Error::CssAuthFailed));
}

// ── read_disc_key ────────────────────────────────────────────────────────

/// The best-effort disc-key REPORT KEY is refused — `read_disc_key` must
/// surface the failure to its caller (who treats it as non-fatal), not
/// silently return `Ok`.
#[test]
fn read_disc_key_refused_is_an_error() {
    let mut t = MockTransport::always(Reply::illegal_request());
    let e = read_disc_key(&mut t, 0).expect_err("drive refused disc-key read");
    assert!(matches!(e, Error::CssAuthFailed));
}

/// A transport fault reading the disc key must classify as a transport
/// failure, not a generic auth failure.
#[test]
fn read_disc_key_transport_fault_is_transport_failure() {
    let mut t = MockTransport::always(Reply::TransportFault);
    let e = read_disc_key(&mut t, 0).expect_err("dead bus");
    assert!(e.is_transport_failure());
}

// ── Full happy-path bus-auth ────────────────────────────────────────────

// A fake drive that plays its half of the CSS handshake for real:
// answers Key1 honestly, and DVD/disc-key probes as success.
struct FakeDvdDrive {
    variant: u8,
    host_challenge: [u8; 10],
}

impl ScsiTransport for FakeDvdDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> scsi::Result<scsi::ScsiResult> {
        use scsi::ScsiResult;
        let ok = |bytes_transferred: usize| ScsiResult {
            status: 0,
            bytes_transferred,
            sense: [0u8; 32],
        };
        match cdb[0] {
            scsi::SCSI_GET_CONFIGURATION => {
                data[6] = 0x00;
                data[7] = 0x10; // DVD-ROM current profile
                Ok(ok(8))
            }
            scsi::SCSI_SEND_KEY => {
                let format = cdb[10] & 0x3F;
                if format == 0x01 {
                    // Host challenge: capture it for the Key1 answer.
                    for i in 0..10 {
                        self.host_challenge[i] = data[4 + (9 - i)];
                    }
                }
                // format 0x03 (Key2) is accepted unconditionally: the
                // real handshake never verifies it drive-side in this
                // primitive (ASF=1 is set on the drive's own say-so).
                Ok(ok(0))
            }
            scsi::SCSI_REPORT_KEY => {
                match cdb[10] & 0x3F {
                    0x00 => {
                        // Allocate AGID 0.
                        data[7] = 0x00;
                        Ok(ok(8))
                    }
                    0x02 => {
                        // Key1, honestly derived from the captured challenge.
                        let key1 = crypt_key(0, self.variant, &self.host_challenge);
                        for i in 0..5 {
                            data[4 + (4 - i)] = key1[i];
                        }
                        Ok(ok(12))
                    }
                    0x01 => {
                        // Drive challenge (arbitrary, fixed).
                        let drive_challenge: [u8; 10] = [9, 8, 7, 6, 5, 4, 3, 2, 1, 0];
                        for i in 0..10 {
                            data[4 + (9 - i)] = drive_challenge[i];
                        }
                        Ok(ok(16))
                    }
                    _ => Ok(ok(0)), // 0x3F release, best-effort
                }
            }
            scsi::SCSI_READ_DISC_STRUCTURE => Ok(ok(2048 + 4)),
            _ => Ok(ok(0)),
        }
    }
}

// End-to-end happy path for the bus-auth handshake (AGID, challenge,
// Key1/Key2, disc-key REPORT KEY), exercising the `Ok` returns that
// the failure-path tests above never reach.
#[test]
fn full_bus_auth_and_disc_key_succeed() {
    let mut t = FakeDvdDrive {
        variant: 7,
        host_challenge: [0u8; 10],
    };
    let agid = establish_authenticated_session(&mut t).expect("full bus-auth handshake succeeds");
    assert_eq!(agid, 0);
    read_disc_key(&mut t, agid).expect("disc-key REPORT KEY succeeds");
}

// The same happy path through the public `unlock` entry point, proving it
// returns `true` on success — the path every failure-injection test above
// deliberately avoids.
#[test]
fn unlock_succeeds_end_to_end() {
    let mut t = FakeDvdDrive {
        variant: 3,
        host_challenge: [0u8; 10],
    };
    let r = unlock(&mut t);
    assert!(r.expect("full unlock succeeds"), "DVD bus-auth unlocks");
}

/// `unlock_css_reads`, without the check for a DVD, also succeeds end to end.
#[test]
fn unlock_css_reads_succeeds() {
    let mut t = FakeDvdDrive {
        variant: 11,
        host_challenge: [0u8; 10],
    };
    // unlock_css_reads doesn't probe GET CONFIGURATION itself (that's
    // `unlock`'s job); it goes straight to bus-auth.
    unlock_css_reads(&mut t, 0).expect("css bus-auth + best-effort disc key succeed");
}

// A drive whose bus-auth succeeds but which refuses the best-effort disc key read, or whose
// bridge gives no answer to it. The bus-auth has opened the reads already, so neither may cost
// the disc; a bus that is dead fails the next read.
struct DiscKeyRefusingDrive(FakeDvdDrive, bool);

impl ScsiTransport for DiscKeyRefusingDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> scsi::Result<scsi::ScsiResult> {
        if cdb[0] == scsi::SCSI_READ_DISC_STRUCTURE {
            if self.1 {
                return Err(scsi::ScsiError {
                    status: scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                    sense: None,
                });
            }
            return Ok(scsi::ScsiResult {
                status: 0x02,
                bytes_transferred: 0,
                sense: [0u8; 32],
            });
        }
        self.0.execute(cdb, dir, data, timeout_ms)
    }
}

#[test]
fn disc_key_refusal_is_non_fatal_to_the_overall_unlock() {
    for no_answer in [false, true] {
        let drive = FakeDvdDrive {
            variant: 5,
            host_challenge: [0u8; 10],
        };
        let mut t = DiscKeyRefusingDrive(drive, no_answer);
        unlock_css_reads(&mut t, 0)
            .expect("bus-auth succeeded; a failed best-effort disc-key read must not fail it");
    }
}

// `crypt_key`'s key_type==2 arm (`PERM_VARIANT[1]`) has no production
// caller (only 0 and 1 are invoked from `authenticate_with_agid`) but
// is a pure, directly-testable function.
#[test]
fn crypt_key_type2_is_distinct_from_type1() {
    let challenge: [u8; 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    assert_ne!(
        crypt_key(1, 9, &challenge),
        crypt_key(2, 9, &challenge),
        "key_type 1 and 2 must diverge (distinct PERM_VARIANT rows)"
    );
}

// ── Stop (stop-design-v5 §2.3, ST-U1) ───────────────────────────────────

/// A drive that completes the CSS bus-auth for real: it answers Key1 for the
/// host challenge under `variant`, serves a challenge, and allocates AGID 1.
struct CssEmu {
    variant: u8,
    host_challenge: [u8; 10],
    /// Answer Key1 with zeros, which matches no variant → CssAuthFailed.
    bad_key1: bool,
}

impl ScsiTransport for CssEmu {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> scsi::Result<scsi::ScsiResult> {
        let mut r = vec![0u8; data.len()];
        // A drive refuses a step under another AGID than it gave, or of another length.
        let step = (cdb[0], cdb[10] & 0x3F);
        if step.1 != 0x3F {
            let given = u8::from(step != (scsi::SCSI_REPORT_KEY, 0x00));
            assert_eq!(cdb[10] >> 6, given, "{cdb:02x?}");
            let len = usize::from(u16::from_be_bytes([cdb[8], cdb[9]]));
            assert_eq!(len, data.len(), "{cdb:02x?}");
        }
        match step {
            (scsi::SCSI_REPORT_KEY, 0x00) => r[7] = 1 << 6, // AGID 1
            (scsi::SCSI_REPORT_KEY, 0x01) => {
                (0..10).for_each(|i| r[4 + 9 - i] = DRIVE_CHALLENGE[i]);
            }
            (scsi::SCSI_REPORT_KEY, 0x02) if !self.bad_key1 => {
                let k = crypt_key(0, self.variant, &self.host_challenge);
                (0..5).for_each(|j| r[4 + j] = k[4 - j]);
            }
            (scsi::SCSI_SEND_KEY, 0x01) => {
                (0..10).for_each(|i| self.host_challenge[i] = data[4 + 9 - i]);
            }
            _ => {}
        }
        if cdb[0] != scsi::SCSI_SEND_KEY {
            data.copy_from_slice(&r);
        }
        Ok(scsi::ScsiResult {
            status: 0,
            bytes_transferred: data.len(),
            sense: [0u8; 32],
        })
    }
}

const DRIVE_CHALLENGE: [u8; 10] = [0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87, 0x98, 0xA9];

fn css_emu() -> CssEmu {
    CssEmu {
        variant: 7,
        host_challenge: [0u8; 10],
        bad_key1: false,
    }
}

// UT4 / G2 (stop-design-v5 §5.2, D9 "Keep holding it"): on success the AGID is
// `defuse`d, so it is still held for `read_disc_key` and never released.
// Per design D9; do not change without a design citation proving otherwise.
#[test]
fn css_success_keeps_agid() {
    use scsi::mock::{StopFake, agid_ledger, is_agid_release};
    let mut t = StopFake::new(css_emu());
    unlock_css_reads(&mut t, 0).expect("the bus-auth completes");
    let (allocs, held) = agid_ledger(&t.log);
    assert_eq!(
        (allocs, held),
        (1, true),
        "one AGID, still held after success"
    );
    assert!(t.cleanups().is_empty(), "no release on success");
    let execs = t.execs();
    let alloc = execs.iter().position(|c| c[0] == 0xA4 && c[10] & 0x3F == 0);
    let after = &execs[alloc.expect("allocated") + 1..];
    assert!(
        !after.iter().any(|c| is_agid_release(c)),
        "no 0x3F after success"
    );
    let disc_key = after.last().expect("the disc-key read follows");
    assert_eq!(
        (disc_key[0], disc_key[7]),
        (0xAD, 0x02),
        "READ DVD STRUCTURE fmt 2"
    );
    assert_eq!(disc_key[10], 1 << 6, "issued under the still-held AGID 1");
}

// SS-7 (evidence): a CSS challenge that fails after allocation releases the
// AGID exactly once, through `execute_cleanup`, even when a Stop caused it.
#[test]
fn css_failed_challenge_releases_agid_once_via_cleanup() {
    use scsi::mock::{StopFake, agid_ledger};
    let stop_at_challenge: fn(&[u8]) -> bool =
        |c| c[0] == scsi::SCSI_SEND_KEY && c[10] & 0x3F == 0x01;
    for cancel in [false, true] {
        let mut emu = css_emu();
        if !cancel {
            emu.bad_key1 = true;
        }
        let mut t = StopFake::new(emu);
        if cancel {
            t.cancel_after = Some(stop_at_challenge);
        }
        let e = establish_authenticated_session(&mut t).expect_err("auth fails");
        assert_eq!(e.is_transport_failure(), cancel, "a Stop is a refusal");
        assert_eq!(agid_ledger(&t.log), (1, false), "cancel={cancel}");
        assert_eq!(
            t.cleanups().len(),
            1,
            "exactly one release, cancel={cancel}"
        );
    }
}

// UT5 (stop-design-v5 §5.2): "zero invalidate CDBs after a cancel" — the
// pre-allocation invalidate loop uses `execute`, so a Stop refuses it.
#[test]
fn invalidate_loops_refused_after_cancel() {
    use scsi::mock::StopFake;
    let mut t = StopFake::new(css_emu());
    t.cancelled = true;
    let e = establish_authenticated_session(&mut t).expect_err("cancelled");
    assert!(e.is_transport_failure());
    assert!(
        t.execs().is_empty(),
        "no CDB reached the drive: {:?}",
        t.log
    );
    assert!(
        t.cleanups().is_empty(),
        "nothing allocated, nothing released"
    );
}

// ── Mutation-hardening: CDB layouts and probe parsing ──────────────────

struct ProfileDrive {
    status: u8,
    transferred: usize,
    hi: u8,
    lo: u8,
}

impl ScsiTransport for ProfileDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> scsi::Result<scsi::ScsiResult> {
        // The header with the current profile, 8 bytes.
        assert_eq!(cdb, [0x46, 0, 0, 0, 0, 0, 0, 0, 8, 0]);
        data[6] = self.hi;
        data[7] = self.lo;
        Ok(scsi::ScsiResult {
            status: self.status,
            bytes_transferred: self.transferred,
            sense: [0u8; 32],
        })
    }
}

#[test]
fn dvd_profile_probe_reads_the_big_endian_current_profile() {
    for (status, transferred, hi, lo, want) in [
        (0, 8, 0x00, 0x10, true),
        (0, 8, 0x00, 0x1F, true),
        (0, 8, 0x00, 0x20, false),
        (0, 8, 0x01, 0x10, false),
        (2, 8, 0x00, 0x10, false),
        (0, 4, 0x00, 0x10, false),
    ] {
        let mut t = ProfileDrive {
            status,
            transferred,
            hi,
            lo,
        };
        assert_eq!(
            mounted_disc_is_dvd(&mut t).unwrap(),
            want,
            "status {status}, {transferred} bytes, profile {hi:02x}{lo:02x}"
        );
    }
}

#[test]
fn bus_auth_invalidates_all_four_agids_before_allocating() {
    let mut t = MockTransport::always(Reply::illegal_request());
    assert!(establish_authenticated_session(&mut t).is_err());
    assert_eq!(t.cdbs.len(), 5, "four invalidations then the allocation");
    for agid in 0..4u8 {
        assert_eq!(t.cdbs[agid as usize], agid_release_cdb(agid).to_vec());
    }
}

#[test]
fn disc_key_read_requests_2052_bytes_under_the_held_agid() {
    let mut t = MockTransport::always(Reply::good(vec![0u8; 2052]));
    read_disc_key(&mut t, 2).expect("disc key read");
    let cdb = &t.cdbs[0];
    assert_eq!(cdb[0], scsi::SCSI_READ_DISC_STRUCTURE);
    assert_eq!(cdb[7], 0x02);
    assert_eq!([cdb[8], cdb[9]], [0x08, 0x04]);
    assert_eq!(cdb[10], 2 << 6);
}

#[test]
fn send_key_cdb_carries_the_high_length_byte() {
    let cdb = send_key_cdb(1, 0x03, 0x0123);
    assert_eq!([cdb[8], cdb[9]], [0x01, 0x23]);
    assert_eq!(cdb[10], (1 << 6) | 0x03);
}

struct KeyRecorder {
    inner: CssEmu,
    key2_payload: Option<Vec<u8>>,
}

impl ScsiTransport for KeyRecorder {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> scsi::Result<scsi::ScsiResult> {
        if cdb[0] == scsi::SCSI_SEND_KEY && cdb[10] & 0x3F == 0x03 {
            self.key2_payload = Some(data.to_vec());
        }
        self.inner.execute(cdb, dir, data, timeout_ms)
    }
}

#[test]
fn host_key2_is_sent_reversed_at_offset_4_of_a_12_byte_payload() {
    let mut t = KeyRecorder {
        inner: css_emu(),
        key2_payload: None,
    };
    establish_authenticated_session(&mut t).expect("bus auth");
    let key2 = crypt_key(1, 7, &DRIVE_CHALLENGE);
    assert_ne!(key2, [0u8; 5]);
    let mut want = vec![0u8; 12];
    want[1] = 0x0A;
    for i in 0..5 {
        want[4 + i] = key2[4 - i];
    }
    assert_eq!(t.key2_payload.expect("Key2 was sent"), want);
}

fn fnv1a(hash: &mut u64, bytes: &[u8]) {
    for b in bytes {
        *hash ^= u64::from(*b);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
}

// Pins every crypt_key output across all key types, variants and a spread of
// challenges so that any change to the cipher is caught.
#[test]
fn crypt_key_known_answers_across_types_variants_and_challenges() {
    let mut seed: u64 = 0x1234_5678_9ABC_DEF0;
    let mut challenges = vec![[0u8; 10], [0xFF; 10], [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]];
    for _ in 0..5 {
        let mut c = [0u8; 10];
        for b in &mut c {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            *b = (seed >> 56) as u8;
        }
        challenges.push(c);
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for key_type in 0..3 {
        for variant in 0..32u8 {
            for c in &challenges {
                fnv1a(&mut hash, &crypt_key(key_type, variant, c));
            }
        }
    }
    let first = crypt_key(0, 0, &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert_eq!(
        (hash, first),
        (0xe93f_b885_7282_b02a, [0xfd, 0x14, 0xd4, 0x74, 0x2a]),
        "crypt_key output changed: {hash:#018x} {first:02x?}"
    );
}

// ── The protection of a disc, and the drive that other crates test with ─────

#[test]
fn the_protection_is_what_the_disc_says() {
    let mut drive = test_util::DvdDrive::new(Vec::new());
    for told in [Some(0), Some(1), Some(2), None] {
        drive.protection = told;
        assert_eq!(protection(&mut drive).expect("an answer"), told);
    }
    let e = protection(&mut MockTransport::always(Reply::TransportFault)).expect_err("dead bus");
    assert!(e.is_transport_failure());
    // Cut before the byte that says it: unknown, not "no protection".
    let mut cut = scsi::mock::StopFake::new(MockTransport::always(Reply::short(vec![0; 8], 4)));
    assert_eq!(protection(&mut cut).expect("an answer"), None);
    let asked = [0xAD, 0, 0, 0, 0, 0, 0, 1, 0, 8, 0, 0];
    assert_eq!(cut.execs(), [&asked.to_vec()]);
}

#[test]
fn a_drive_gives_scrambled_sectors_out_only_after_a_login() {
    let (wire, _) = crate::test_util::title_vob(&[0x42, 0x13, 0x37, 0xBE, 0xEF], 1);
    let read = |drive: &mut test_util::DvdDrive| {
        let mut buf = [0u8; crate::SECTOR_LEN];
        let read = [0x28, 0, 0, 0, 0, 1, 0, 0, 1, 0];
        let r = drive.execute(&read, DataDirection::FromDevice, &mut buf, 1);
        let r = r.expect("an answer");
        assert_eq!(r.status == 0, buf == wire[2048..4096]);
        r.status == 0
    };
    let mut drive = test_util::DvdDrive::new(wire.clone());
    assert!(!read(&mut drive));
    drive.refuse = true;
    assert!(!unlock(&mut drive).expect("an answer"));
    assert!(!read(&mut drive));
    drive.refuse = false;
    assert!(unlock(&mut drive).expect("an answer"));
    assert!(read(&mut drive));
}
