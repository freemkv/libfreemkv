//! A drive that plays its side of the login with real signatures, under the made-up authority.

use super::{aes_cmac_16, compute_bus_key, ecdsa_sign, ecdsa_verify, generate_host_key_pair};
use crate::crypto::aes_ecb_encrypt;
use crate::login::scsi::{DataDirection, ScsiTransport};

/// Plays the DRIVE side of a genuine AACS 1.0 handshake: type-0x01 cert signed
/// by its own test LA key, step-6 signed with the cert key, same bus key as the
/// host (ECDH symmetric). Auth + VID read SUCCEED, then dies on read-data-keys.
pub struct DriveEmu {
    /// Public half of the synthetic AACS 1.0 LA anchor. A test
    /// threads `la_x`/`la_y` into `run_cert_handshake_with_anchors`; the private
    /// half signs `cert` once, in `new`.
    pub la_x: [u8; 20],
    /// Its other half.
    pub la_y: [u8; 20],
    /// Drive long-term (certificate) keypair: its public half is embedded in
    /// `cert`, and it signs the step-6 drive key point.
    lt_priv: [u8; 20],
    /// The 92-byte type-0x01 drive certificate (LA-signed, embeds the
    /// long-term public key).
    pub cert: Vec<u8>,
    /// Ephemeral ECDH keypair — the "drive key point" the host multiplies
    /// against, and the drive's own half of the shared bus key.
    eph_priv: [u8; 20],
    eph_x: [u8; 20],
    eph_y: [u8; 20],
    /// The Volume ID of the disc.
    pub vid: [u8; 16],
    /// The Pre-recorded Media Serial Number; `None` refuses its read.
    pub serial: Option<[u8; 16]>,
    bus_key: Option<[u8; 16]>,
    /// The nonce the drive issues at step 5, which the host must sign at
    /// step 7 (over `drive_nonce || host_key_point_x || host_key_point_y`).
    drive_nonce: [u8; 20],
    /// The host nonce captured at step 4 (SEND KEY 0x01), which the drive
    /// signs at step 6 (over `host_nonce || drive_key_point`).
    host_nonce: [u8; 20],
    /// When set, the drive verifies the host's step-8 signature against
    /// this host-cert public key over the EXACT step-7 layout, and records
    /// the result in `host_sig_ok` — pinning the production signed-data
    /// layout the way a real drive checks it.
    pub host_cert_pub: Option<([u8; 20], [u8; 20])>,
    /// Result of the step-8 host-signature check (`None` until SEND KEY
    /// format 0x02 arrives, and only when `host_cert_pub` is set).
    pub host_sig_ok: Option<bool>,
    /// When set, format-0x84 (read-data-keys) is served a genuine non-zero
    /// response instead of the default dead-bus behaviour, letting
    /// `run_cert_handshake` run all the way to its `Ok` return.
    pub serve_data_keys: bool,
    /// The read data key that a login gets; takes the place of both settings around it.
    pub read_data_key: Option<[u8; 16]>,
    /// When set, format-0x84 is served an all-ZERO (but GOOD-status)
    /// response: a non-transport `AacsDataKey` failure, so `run_cert_handshake`
    /// returns `Ok` with `read_data_key: None` + `read_data_key_err: Some` —
    /// the "auth+VID OK, drive served no bus key" path.
    pub serve_zero_data_keys: bool,
    /// When set, the VID read (format 0x80) faults the bus (transport error).
    pub fault_on_vid_read: bool,
    /// When set, the VID read returns a GOOD-status VID with a CORRUPTED MAC
    /// (Error::AacsVidMac), for the post-auth VID/MAC-failure paths.
    pub bad_vid_mac: bool,
    /// Set once the Volume ID is served: a later login is the one for the data keys.
    pub vid_read: bool,
    /// Every 92-byte host cert the host shipped at SEND KEY format 0x01
    /// (step 4) before the Volume ID was read, in order. Lets a test assert a locally-skipped cert never
    /// reached the drive at all (no wasted round-trip).
    pub certs_sent: Vec<Vec<u8>>,
    /// Reject this many initial SEND KEY format-0x01 cert-sends with a
    /// CHECK CONDITION / 6F/00 (AACS copy-protection key-exchange failure —
    /// the shape of an HRL revocation), then behave normally. Models a
    /// drive that revokes a structurally-valid host cert.
    pub revoke_cert_sends: usize,
    /// When set, the step-6 key-point signature is corrupted on the wire
    /// (a drive-side failure no host cert can fix).
    pub bad_step6_sig: bool,
    /// Answer this many initial drive-cert reads (REPORT KEY 0x01) with a
    /// GOOD-status, all-zero (type 0x00) certificate.
    pub zero_drive_cert_reads: usize,
    /// The disc is an HD DVD and no Blu-ray. A read for the other kind is refused.
    pub hd_dvd: bool,
    /// Every CDB issued, in order (lets a test assert the AGID was released).
    pub cdbs: Vec<Vec<u8>>,
}

impl Default for DriveEmu {
    fn default() -> Self {
        Self::new()
    }
}

impl DriveEmu {
    /// A Bus-Encryption-Capable drive (cert byte 1 bit 0 set).
    pub fn new() -> Self {
        Self::with_bec(true)
    }

    /// A drive that can encrypt the bus, or not.
    pub fn with_bec(bec: bool) -> Self {
        let (la_x, la_y) = super::test_util::la_anchor();
        let (lt_priv, lt_x, lt_y) = generate_host_key_pair();
        let (eph_priv, eph_x, eph_y) = generate_host_key_pair();
        let mut cert = vec![0u8; 92];
        (cert[0], cert[1]) = (0x01, u8::from(bec));
        cert[12..32].copy_from_slice(&lt_x);
        cert[32..52].copy_from_slice(&lt_y);
        super::test_util::sign(&mut cert);
        let mut drive_nonce = [0u8; 20];
        use rand::Rng;
        rand::rng().fill_bytes(&mut drive_nonce);
        DriveEmu {
            la_x,
            la_y,
            lt_priv,
            cert,
            eph_priv,
            eph_x,
            eph_y,
            vid: [0x5Au8; 16],
            serial: None,
            bus_key: None,
            drive_nonce,
            host_nonce: [0u8; 20],
            host_cert_pub: None,
            host_sig_ok: None,
            serve_data_keys: false,
            read_data_key: None,
            serve_zero_data_keys: false,
            fault_on_vid_read: false,
            bad_vid_mac: false,
            vid_read: false,
            certs_sent: Vec::new(),
            revoke_cert_sends: 0,
            bad_step6_sig: false,
            zero_drive_cert_reads: 0,
            hd_dvd: false,
            cdbs: Vec::new(),
        }
    }
}

// A drive refuses a SEND KEY whose CDB or list header gives another length than is sent.
pub(super) fn assert_list_lengths(cdb: &[u8], list: &[u8]) {
    let be16 = |b: &[u8]| usize::from(u16::from_be_bytes([b[0], b[1]]));
    assert_eq!(be16(&cdb[8..10]), list.len(), "parameter list length");
    assert_eq!(be16(list) + 2, list.len(), "data length in the header");
}

impl ScsiTransport for DriveEmu {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> crate::login::scsi::Result<crate::login::scsi::ScsiResult> {
        self.cdbs.push(cdb.to_vec());
        let ok = |payload: Vec<u8>, data: &mut [u8]| {
            let n = payload.len().min(data.len());
            data[..n].copy_from_slice(&payload[..n]);
            Ok(crate::login::scsi::ScsiResult {
                status: 0,
                bytes_transferred: n,
                sense: [0u8; 32],
            })
        };
        match cdb[0] {
            crate::login::scsi::SCSI_REPORT_KEY => match cdb[10] & 0x3F {
                0x3F => ok(vec![0u8; 2], data), // invalidate
                0x00 => ok(vec![0u8; 8], data), // AGID alloc → agid 0
                0x01 if self.zero_drive_cert_reads > 0 => {
                    self.zero_drive_cert_reads -= 1;
                    ok(vec![0u8; 116], data)
                }
                0x01 => {
                    // drive cert (type 0x01, LA-signed) + nonce.
                    let mut r = vec![0u8; 116];
                    r[4..24].copy_from_slice(&self.drive_nonce);
                    r[24..116].copy_from_slice(&self.cert);
                    ok(r, data)
                }
                0x02 => {
                    // drive key point x[4..24], y[24..44] + a signature over
                    // host_nonce||x||y by the LONG-TERM cert key (verified
                    // host-side against cert_pub_key(drive_cert)).
                    let mut signed = [0u8; 60];
                    signed[..20].copy_from_slice(&self.host_nonce);
                    signed[20..40].copy_from_slice(&self.eph_x);
                    signed[40..60].copy_from_slice(&self.eph_y);
                    let (sr, mut ss) = ecdsa_sign(&self.lt_priv, &signed);
                    if self.bad_step6_sig {
                        ss[19] ^= 0xFF;
                    }
                    let mut r = vec![0u8; 84];
                    r[4..24].copy_from_slice(&self.eph_x);
                    r[24..44].copy_from_slice(&self.eph_y);
                    r[44..64].copy_from_slice(&sr);
                    r[64..84].copy_from_slice(&ss);
                    ok(r, data)
                }
                // The certificate without a login.
                0x38 => ok([&[0u8, 0x5E, 0, 0][..], &self.cert].concat(), data),
                _ => ok(vec![0u8; 2], data),
            },
            crate::login::scsi::SCSI_SEND_KEY => {
                assert_list_lengths(cdb, data);
                if cdb[10] & 0x3F == 0x01 {
                    // Step 4: host cert + nonce. Capture the host nonce (the
                    // drive signs it at step 6) and record the cert bytes so a
                    // test can prove a locally-skipped cert never got here.
                    self.host_nonce.copy_from_slice(&data[4..24]);
                    if !self.vid_read {
                        self.certs_sent.push(data[24..116].to_vec());
                    }
                    if self.certs_sent.len() <= self.revoke_cert_sends {
                        // Revoke this cert: CHECK CONDITION / 6F/00.
                        let mut sense = [0u8; 32];
                        sense[2] = 0x05; // ILLEGAL REQUEST
                        sense[12] = 0x6F; // copy-protection key-exchange failure
                        sense[13] = 0x00;
                        return Ok(crate::login::scsi::ScsiResult {
                            status: crate::login::scsi::SCSI_STATUS_CHECK_CONDITION,
                            bytes_transferred: 0,
                            sense,
                        });
                    }
                }
                if cdb[10] & 0x3F == 0x02 {
                    // host key point arrives in the ToDevice buffer; derive
                    // the shared bus key from the drive side (eph_priv ×
                    // host_point) — equals host_priv × drive_point.
                    let mut hx = [0u8; 20];
                    let mut hy = [0u8; 20];
                    hx.copy_from_slice(&data[4..24]);
                    hy.copy_from_slice(&data[24..44]);
                    self.bus_key = compute_bus_key(&self.eph_priv, &hx, &hy);

                    // If asked to, verify the host's signature exactly as a
                    // real drive would: over drive_nonce || host_x || host_y
                    // (the step-7 layout), using the host cert public key.
                    if let Some((hpx, hpy)) = self.host_cert_pub {
                        let mut sr = [0u8; 20];
                        let mut ss = [0u8; 20];
                        sr.copy_from_slice(&data[44..64]);
                        ss.copy_from_slice(&data[64..84]);
                        let mut signed = [0u8; 60];
                        signed[..20].copy_from_slice(&self.drive_nonce);
                        signed[20..40].copy_from_slice(&hx);
                        signed[40..60].copy_from_slice(&hy);
                        self.host_sig_ok = Some(ecdsa_verify(&hpx, &hpy, &sr, &ss, &signed));
                    }
                }
                ok(vec![], data)
            }
            crate::login::scsi::SCSI_READ_DISC_STRUCTURE if (cdb[1] == 0) != self.hd_dvd => {
                // CANNOT READ MEDIUM, INCOMPATIBLE FORMAT
                let mut sense = [0u8; 32];
                (sense[2], sense[12], sense[13]) = (0x05, 0x30, 0x02);
                Ok(crate::login::scsi::ScsiResult {
                    status: crate::login::scsi::SCSI_STATUS_CHECK_CONDITION,
                    bytes_transferred: 0,
                    sense,
                })
            }
            crate::login::scsi::SCSI_READ_DISC_STRUCTURE => match cdb[7] {
                0x80 | 0x81 if cdb[7] == 0x80 || self.serial.is_some() => {
                    if self.fault_on_vid_read {
                        return Err(crate::login::scsi::ScsiError {
                            status: crate::login::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                            sense: None,
                        });
                    }
                    // MMC-6 4.22.4.2: the drive ends the login with this read.
                    let bus = self.bus_key.take().expect("bus key derived at step 8");
                    let id = match cdb[7] {
                        0x80 => self.vid,
                        _ => self.serial.unwrap(),
                    };
                    self.vid_read |= cdb[7] == 0x80;
                    let mut mac = aes_cmac_16(&id, &bus);
                    if self.bad_vid_mac {
                        mac[0] ^= 0xFF; // corrupt the MAC → Error::AacsVidMac
                    }
                    let mut r = vec![0u8; 36];
                    r[4..20].copy_from_slice(&id);
                    r[20..36].copy_from_slice(&mac);
                    ok(r, data)
                }
                // Format 0x84: the bus dies here, unless the test asked for an answer.
                _ => {
                    let bus = self.bus_key.take().filter(|_| cdb[7] != 0x81);
                    let Some(bus) = bus else {
                        // After the login has ended, or no serial number: refused (6F/01).
                        let mut sense = [0u8; 32];
                        (sense[2], sense[12], sense[13]) = (0x05, 0x6F, 0x01);
                        return Ok(crate::login::scsi::ScsiResult {
                            status: crate::login::scsi::SCSI_STATUS_CHECK_CONDITION,
                            bytes_transferred: 0,
                            sense,
                        });
                    };
                    if let Some(key) = &self.read_data_key {
                        let key = aes_ecb_encrypt(&bus, key);
                        ok([&[0u8, 0x22, 0, 0][..], &key, &[0x7C; 16]].concat(), data)
                    } else if self.serve_zero_data_keys {
                        // GOOD status, all-zero block: read_data_keys rejects
                        // it (AacsDataKey, non-transport) → Ok with no bus key.
                        ok(vec![0u8; 36], data)
                    } else if self.serve_data_keys {
                        let mut r = vec![0u8; 36];
                        r[4..20].copy_from_slice(&[0x7Bu8; 16]); // enc read data key
                        r[20..36].copy_from_slice(&[0x7Cu8; 16]); // enc write data key
                        ok(r, data)
                    } else {
                        Err(crate::login::scsi::ScsiError {
                            status: crate::login::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                            sense: None,
                        })
                    }
                }
            },
            _ => ok(vec![0u8; 2], data),
        }
    }
}
