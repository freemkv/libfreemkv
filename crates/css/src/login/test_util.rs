//! A DVD drive for tests: like a real one it keeps its scrambled sectors to itself until a program
//! has logged in, and it checks the login.

use super::crypt_key;
use super::scsi::{self, DataDirection, ScsiResult, ScsiTransport};
use crate::SECTOR_LEN;

const VARIANT: u8 = 7;
const CHALLENGE: [u8; 10] = [9, 8, 7, 6, 5, 4, 3, 2, 1, 0];

/// A drive with a disc in it.
pub struct DvdDrive {
    image: Vec<u8>,
    /// What [`protection`](super::protection) gets to know; `None`: the drive does not tell.
    pub protection: Option<u8>,
    /// What the drive says of its region; `None`: nothing.
    pub region: Option<[u8; 8]>,
    /// Refuse every login.
    pub refuse: bool,
    host_challenge: [u8; 10],
    logged_in: bool,
}

impl DvdDrive {
    /// A drive that holds `image`, a disc that says it has CSS.
    pub fn new(image: Vec<u8>) -> Self {
        DvdDrive {
            image,
            protection: Some(1),
            region: None,
            refuse: false,
            host_challenge: [0; 10],
            logged_in: false,
        }
    }

    fn read(&self, cdb: &[u8], data: &mut [u8]) -> ScsiResult {
        let start = u32::from_be_bytes([cdb[2], cdb[3], cdb[4], cdb[5]]) as usize * SECTOR_LEN;
        let len = usize::from(u16::from_be_bytes([cdb[7], cdb[8]])) * SECTOR_LEN;
        let Some(sectors) = self.image.get(start..start + len) else {
            return refused(0x21, 0x00);
        };
        let scrambled = |s: &[u8]| s.get(0x14).is_some_and(|flags| flags & 0x30 != 0);
        if !self.logged_in && sectors.chunks(SECTOR_LEN).any(scrambled) {
            // READ OF SCRAMBLED SECTOR WITHOUT AUTHENTICATION.
            return refused(0x6F, 0x03);
        }
        answer(data, sectors)
    }
}

impl ScsiTransport for DvdDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        _direction: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> scsi::Result<ScsiResult> {
        let format = cdb.get(10).map_or(0, |b| b & 0x3F);
        Ok(match (cdb[0], format) {
            // A DVD-ROM is in the drive.
            (scsi::SCSI_GET_CONFIGURATION, _) => answer(data, &[0, 0, 0, 0, 0, 0, 0, 0x10]),
            // READ CAPACITY: the last sector and the length of each.
            (0x25, _) => {
                let last = (self.image.len() / SECTOR_LEN).saturating_sub(1) as u32;
                let len = (SECTOR_LEN as u32).to_be_bytes();
                answer(data, &[last.to_be_bytes(), len].concat())
            }
            // READ(10).
            (0x28, _) => self.read(cdb, data),
            (scsi::SCSI_READ_DISC_STRUCTURE, _) if cdb[7] == 0x01 => match self.protection {
                Some(kind) => answer(data, &[0, 6, 0, 0, kind, 0, 0, 0]),
                None => refused(0x24, 0x00),
            },
            (scsi::SCSI_REPORT_KEY, 0x08) => match self.region {
                Some(region) => answer(data, &region),
                None => refused(0x24, 0x00),
            },
            (scsi::SCSI_REPORT_KEY | scsi::SCSI_SEND_KEY, 0x01..0x3F) if self.refuse => {
                refused(0x6F, 0x00)
            }
            (scsi::SCSI_REPORT_KEY, 0x00) => answer(data, &[0; 8]),
            (scsi::SCSI_SEND_KEY, 0x01) => {
                self.host_challenge = from_wire(&data[4..]);
                answer(&mut [], &[])
            }
            (scsi::SCSI_REPORT_KEY, 0x02) => {
                to_wire(data, &crypt_key(0, VARIANT, &self.host_challenge))
            }
            (scsi::SCSI_REPORT_KEY, 0x01) => to_wire(data, &CHALLENGE),
            (scsi::SCSI_SEND_KEY, 0x03) => {
                self.logged_in = from_wire::<5>(&data[4..]) == crypt_key(1, VARIANT, &CHALLENGE);
                match self.logged_in {
                    true => answer(&mut [], &[]),
                    false => refused(0x6F, 0x00),
                }
            }
            _ => answer(&mut [], &[]),
        })
    }
}

// Numbers of a login go over the wire back to front.
fn from_wire<const N: usize>(data: &[u8]) -> [u8; N] {
    std::array::from_fn(|i| data[N - 1 - i])
}

fn to_wire<const N: usize>(data: &mut [u8], number: &[u8; N]) -> ScsiResult {
    let back: [u8; N] = from_wire(number);
    let mut out = vec![0; data.len()];
    out[4..4 + N].copy_from_slice(&back);
    answer(data, &out)
}

fn answer(data: &mut [u8], with: &[u8]) -> ScsiResult {
    let len = with.len().min(data.len());
    data[..len].copy_from_slice(&with[..len]);
    ScsiResult {
        status: 0,
        bytes_transferred: len,
        sense: [0; 32],
    }
}

// CHECK CONDITION with an ILLEGAL REQUEST.
fn refused(asc: u8, ascq: u8) -> ScsiResult {
    let mut sense = [0; 32];
    (sense[2], sense[12], sense[13]) = (0x05, asc, ascq);
    ScsiResult {
        status: 0x02,
        bytes_transferred: 0,
        sense,
    }
}
