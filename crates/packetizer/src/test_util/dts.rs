//! Writes DTS core frames and extension substreams.

use crate::codec::dts::{DTS_CORE_SYNC, DTS_EXT_AUDIO_XCH, DTS_HD_EXT_SYNC, SYNCWORD_BYTES};
use crate::decode_ts::test_es::BitWriter;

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
    let mut b = BitWriter::default();
    b.u(32, u64::from(u32::from_be_bytes(DTS_HD_EXT_SYNC)))
        .u(8, 0) // user defined
        .u(2, u64::from(index)) // nExtSSIndex
        .u(1, u64::from(wide))
        .u(if wide { 12 } else { 8 }, 0)
        .u(fbits, 0)
        .u(1, 1) // static fields present
        .u(2, 2) // reference clock: 48 kHz
        .u(3, 0) // 512 samples
        .u(1, 1) // timecode present
        .u(32, 0) // timecode
        .u(4, 0)
        .u(3, 1) // two presentations
        .u(3, 1) // two assets
        .u(index + 1, 1) // presentation 0: EXSS 0 active
        .u(index + 1, (1 << (index + 1)) - 1); // presentation 1: every EXSS active
    for _ in 0..(1 + index + 1) {
        b.u(8, 1); // nuActiveAssetMask per active EXSS
    }
    b.u(1, 1) // mixing metadata
        .u(2, 0)
        .u(2, 1) // 8-bit speaker masks
        .u(2, 1) // two mix configurations
        .u(8, 0x0F)
        .u(8, 0xFF)
        .u(fbits, 0) // nuAssetFsize, asset 0
        .u(fbits, 0) // nuAssetFsize, asset 1
        .u(9, 0) // descriptor size
        .u(3, 0) // asset index
        .u(1, 1) // asset type
        .u(4, 0)
        .u(1, 1) // language "eng"
        .u(24, 0x656E67)
        .u(1, 1) // two bytes of info text
        .u(10, 1)
        .u(16, 0)
        .u(5, 23) // 24-bit
        .u(4, 13) // max sample rate code
        .u(8, u64::from(total - 1));
    b.take()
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
