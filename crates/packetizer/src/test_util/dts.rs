//! Writes DTS core frames and extension substreams.

use crate::codec::dts::{DTS_CORE_SYNC, DTS_EXT_AUDIO_XCH, DTS_HD_EXT_SYNC, SYNCWORD_BYTES};

pub fn make_dts_core(size: usize) -> Vec<u8> {
    let fsize = size - 1;
    let mut data = vec![0u8; size];
    data[0..4].copy_from_slice(&DTS_CORE_SYNC);
    // byte4: FTYPE(1) SHORT(5) CPF(0) NBLKS-high(0). FTYPE=1 (NORMAL frame);
    // SHORT=31 makes deficit_samples=32=DTS_PCMBLOCK_SAMPLES, required by the
    // decodability gate for a normal frame. (0x80 | (31 << 2) = 0xFC.)
    data[4] = 0x80 | (31u8 << 2);
    // NBLKS = 15 → (15+1)*32 = 512 samples/frame (the DVD/UHD DTS-core norm).
    // NBLKS is byte4 bit0 + byte5 bits7-2; here byte4 bit0 = 0, byte5 = 15<<2.
    data[5] = (15u8 << 2) | ((fsize >> 12) & 0x03) as u8;
    data[6] = ((fsize >> 4) & 0xFF) as u8;
    data[7] = (data[7] & 0x0F) | (((fsize & 0x0F) << 4) as u8);
    // SFREQ = 13 → 48 kHz (byte8 bits5-2). Only when the header byte exists.
    if size > 8 {
        data[8] = 13u8 << 2;
    }
    data
}

// MSB-first bit writer for building headers field by field.
#[derive(Default)]
pub struct Bits {
    data: Vec<u8>,
    bit: usize,
}

impl Bits {
    pub fn put(&mut self, width: u32, value: u32) -> &mut Self {
        for i in (0..width).rev() {
            if self.bit.is_multiple_of(8) {
                self.data.push(0);
            }
            if (value >> i) & 1 == 1 {
                *self.data.last_mut().unwrap() |= 0x80 >> (self.bit % 8);
            }
            self.bit += 1;
        }
        self
    }
}

// Overwrite `width` bits of `data` starting at bit `at` (MSB-first).
pub fn set_bits(data: &mut [u8], at: usize, width: u32, value: u32) {
    for i in 0..width as usize {
        let mask = 0x80u8 >> ((at + i) % 8);
        if (value >> (width as usize - 1 - i)) & 1 == 1 {
            data[(at + i) / 8] |= mask;
        } else {
            data[(at + i) / 8] &= !mask;
        }
    }
}

// An EXSS (index `index`) whose first asset declares `total` channels, with every optional
// field the walk skips: timecode, two presentations, mixing metadata, asset type, language
// and info text. Size fields are not read by the walk and stay 0.
pub fn exss_with_total(index: u32, total: u32) -> Vec<u8> {
    exss_header(index, false, total)
}

// As `exss_with_total`, with a long (`wide`: 12-bit header size, 20-bit sizes) header.
pub fn exss_header(index: u32, wide: bool, total: u32) -> Vec<u8> {
    let fbits = if wide { 20 } else { 16 };
    let mut b = Bits::default();
    b.put(32, u32::from_be_bytes(DTS_HD_EXT_SYNC))
        .put(8, 0) // user defined
        .put(2, index) // nExtSSIndex
        .put(1, u32::from(wide))
        .put(if wide { 12 } else { 8 }, 0)
        .put(fbits, 0)
        .put(1, 1) // static fields present
        .put(2, 2) // reference clock: 48 kHz
        .put(3, 0) // 512 samples
        .put(1, 1) // timecode present
        .put(32, 0) // timecode
        .put(4, 0)
        .put(3, 1) // two presentations
        .put(3, 1) // two assets
        .put(index + 1, 1) // presentation 0: EXSS 0 active
        .put(index + 1, (1 << (index + 1)) - 1); // presentation 1: every EXSS active
    for _ in 0..(1 + index + 1) {
        b.put(8, 1); // nuActiveAssetMask per active EXSS
    }
    b.put(1, 1) // mixing metadata
        .put(2, 0)
        .put(2, 1) // 8-bit speaker masks
        .put(2, 1) // two mix configurations
        .put(8, 0x0F)
        .put(8, 0xFF)
        .put(fbits, 0) // nuAssetFsize, asset 0
        .put(fbits, 0) // nuAssetFsize, asset 1
        .put(9, 0) // descriptor size
        .put(3, 0) // asset index
        .put(1, 1) // asset type
        .put(4, 0)
        .put(1, 1) // language "eng"
        .put(24, 0x656E67)
        .put(1, 1) // two bytes of info text
        .put(10, 1)
        .put(16, 0)
        .put(5, 23) // 24-bit
        .put(4, 13) // max sample rate code
        .put(8, total - 1);
    b.data
}

/// A DTS access unit: a 96-byte core frame with the given `AMODE`, `LFF` and XCh flag,
/// followed by an EXSS declaring `exss_total` channels when given.
pub fn dts_au(amode: u32, lff: u32, xch: bool, exss_total: Option<u32>) -> Vec<u8> {
    let mut au = make_dts_core(96);
    let header = SYNCWORD_BYTES * 8;
    set_bits(&mut au, header + 28, 6, amode);
    set_bits(&mut au, header + 48, 3, DTS_EXT_AUDIO_XCH);
    set_bits(&mut au, header + 51, 1, u32::from(xch));
    set_bits(&mut au, header + 53, 2, lff);
    if let Some(total) = exss_total {
        au.extend(exss_with_total(0, total));
    }
    au
}
