//! Headers of Dolby Digital and Dolby Digital Plus frames.

/// A synthetic legacy AC-3 header: syncword, crc, fscod=0 (48k),
/// frmsizecod, bsid=8, bsmod=0, acmod=7 (3/2), lfeon=1 → 5.1.
pub fn ac3_frame_5_1() -> Vec<u8> {
    // Bytes 4..7: fscod 0, frmsizecod 22 | bsid 8, bsmod 0 | acmod 7, cmix 0, surmix 0, lfeon 1.
    vec![0x0B, 0x77, 0x00, 0x00, 0x16, 0x40, 0xE1, 0x00]
}

/// AC-3 syncframe with every BSI field distinct: fscod=1 (44.1 kHz),
/// frmsizecod=37 (bit_rate_code 18), bsid=8, bsmod=5, acmod=6 (2/2),
/// lfeon=1 -> 4.1 = 5 channels.
pub fn ac3_frame_distinct() -> Vec<u8> {
    vec![0x0B, 0x77, 0x00, 0x00, 0x65, 0x45, 0xC4, 0x00]
}

/// Annex-E syncframe with every field distinct: frmsiz=0x123 (292 words
/// -> 584 bytes), fscod=1 (44.1 kHz), numblkscod=0 (1 block -> 256 samples),
/// acmod=5 (3/1), lfeon=1 -> 5 channels, bsid=16.
pub fn eac3_frame_distinct() -> Vec<u8> {
    vec![0x0B, 0x77, 0x01, 0x23, 0x4B, 0x80, 0x00]
}
