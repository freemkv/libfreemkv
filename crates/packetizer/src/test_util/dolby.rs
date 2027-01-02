//! Headers of Dolby Digital and Dolby Digital Plus frames.

/// A synthetic legacy AC-3 header: syncword, crc, fscod=0 (48k),
/// frmsizecod, bsid=8, bsmod=0, acmod=7 (3/2), lfeon=1 → 5.1.
// Underscores here mark BITFIELD boundaries in the header being built (e.g. a
// 5-bit field then a 3-bit field), not thousands-style digit groups — regrouping
// them uniformly would satisfy the lint by destroying the only thing they encode.
#[allow(clippy::unusual_byte_groupings)]
pub fn ac3_frame_5_1() -> Vec<u8> {
    let mut f = vec![0x0B, 0x77, 0x00, 0x00];
    // byte4: fscod(2)=0 | frmsizecod(6)=0b010110 (22)
    f.push(0b00_010110);
    // byte5: bsid(5)=8 (0b01000) | bsmod(3)=0
    f.push(0b01000_000);
    // byte6: acmod(3)=7 (0b111) | cmixlev(2) | surmixlev(2) | lfeon(1)...
    // acmod=7 has centre (needs cmixlev) and surround (needs surmixlev):
    // 111 | 00 | 00 | 1(lfeon) = 0b111_00_00_1
    f.push(0b111_00_00_1);
    f.push(0x00);
    f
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
