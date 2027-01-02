//! What the core header of a DTS access unit says of itself, as a container describes it.

use super::dts::{DTS_AMODE_CHANNELS, DTS_HD_EXT_SYNC};
use crate::disc::Codec;

/// DTS core `SFREQ` (4-bit) → sample rate (Hz); 0 marks an invalid code
/// (0, 4, 5, 9, 10). Codes 14 and 15 map to 96 kHz / 192 kHz.
const DTS_SFREQ: [u32; 16] = [
    0, 8_000, 16_000, 32_000, 0, 0, 11_025, 22_050, 44_100, 0, 0, 12_000, 24_000, 48_000, 96_000,
    192_000,
];
// DTS core base channel count per AMODE (ETSI TS 102 114 §5.3.1), as the parser counts them.
const DTS_AMODE_CH: [u8; 16] = DTS_AMODE_CHANNELS;

// Extension substream sync word, and the XLL (lossless) one inside it (FFmpeg
// DCA_SYNCWORD_XLL).
const DTS_EXSS_SYNC: [u8; 4] = DTS_HD_EXT_SYNC;
const DTS_XLL_SYNC: [u8; 4] = [0x41, 0xA2, 0x95, 0x47];

/// Which DTS-HD variant an access unit is: lossless with an XLL component, else high
/// resolution when an extension follows a core. `None` when neither shows.
pub(crate) fn dts_hd_codec(au: &[u8]) -> Option<Codec> {
    let core = parse_dts(au);
    let body = match &core {
        Some(c) => au.get(c.core_size as usize..)?,
        None => au,
    };
    let at = body.windows(4).position(|w| w == DTS_EXSS_SYNC)?;
    if body[at..].windows(4).any(|w| w == DTS_XLL_SYNC) {
        Some(Codec::DtsHdMa)
    } else {
        core.map(|_| Codec::DtsHdHr)
    }
}

/// Decoded DTS core parameters needed for the `ddts` box.
pub(crate) struct DtsConfig {
    pub sample_rate: u32,
    pub channels: u16,
    pub amode: u8,
    pub lfe: bool,
    pub core_size: u32,
    /// Samples per frame ((NBLKS+1)·32).
    pub frame_samples: u32,
    /// Whether a DTS-HD extension substream follows the core.
    pub has_extension: bool,
    pub channel_layout: u16,
}

/// Parse the DTS core header (ETSI TS 102 114 §5.3.1), starting at the
/// 0x7FFE8001 big-endian core sync. Returns `None` if too short / no sync.
pub(crate) fn parse_dts(frame: &[u8]) -> Option<DtsConfig> {
    let start = (0..frame.len().saturating_sub(3)).find(|&i| {
        frame[i] == 0x7F && frame[i + 1] == 0xFE && frame[i + 2] == 0x80 && frame[i + 3] == 0x01
    })?;
    let f = &frame[start..];
    if f.len() < 11 {
        return None;
    }
    // Bit fields after the 32-bit sync (MSB-first):
    // FTYPE1 SHORT5 CPF1 NBLKS7 FSIZE14 AMODE6 SFREQ4 RATE5 ...
    let nblks = (((f[4] & 0x01) as u32) << 6) | ((f[5] >> 2) as u32 & 0x3F);
    let fsize = (((f[5] & 0x03) as u32) << 12) | ((f[6] as u32) << 4) | ((f[7] >> 4) as u32 & 0x0F);
    let amode = (((f[7] & 0x0F) << 2) | ((f[8] >> 6) & 0x03)) as usize;
    let sfreq = ((f[8] >> 2) & 0x0F) as usize;
    // LFF is 2 bits at bit offset 85 → byte10 bits 2-1.
    let lff = (f[10] >> 1) & 0x03;
    let lfe = lff == 1 || lff == 2;

    let sample_rate = DTS_SFREQ[sfreq];
    if sample_rate == 0 {
        return None;
    }
    // AMODE is a 6-bit field, so 16..=63 are reachable but RESERVED (ETSI TS 102 114) —
    // no channel count or speaker mask is known for them. Refuse rather than guess: the
    // old `unwrap_or(6)` invented a count the speaker mask could not match.
    let base_ch = *DTS_AMODE_CH.get(amode)?;
    let mut channels = base_ch as u16 + lfe as u16;
    let mut channel_layout = dts_channel_layout(amode, lfe);
    // EXT_AUDIO_ID 0 (XCh) with EXT_AUDIO set, bits 80-83: a rear centre beside the core.
    const CS: u16 = 0x0010;
    if f[10] & 0xF0 == 0x10 && channel_layout & CS == 0 {
        channels += 1;
        channel_layout |= CS;
    }
    // DTS-HD extension substream sync after the core frame. It begins at byte core_size
    // (= fsize + 1): searching inside the compressed core would false-positive, mislabeling
    // dtsc as dtsh.
    let ext_sync_start = (fsize as usize + 1).min(f.len());
    let has_extension = f
        .windows(4)
        .skip(ext_sync_start)
        .any(|w| w == DTS_EXSS_SYNC);

    Some(DtsConfig {
        sample_rate,
        channels,
        amode: amode as u8,
        lfe,
        core_size: fsize + 1,
        frame_samples: (nblks + 1) * 32,
        has_extension,
        channel_layout,
    })
}

// `ddts` ChannelLayout speaker mask per core AMODE (bit0=C, bit1=L/R,... bit15=Lhr/Rhr; paired
// bits = two speakers). Must stay consistent with DTS_AMODE_CH.
const DTS_AMODE_LAYOUT: [u16; 16] = [
    0x0001, // 0  A                      → C
    0x0002, // 1  A + B (dual mono)      → L/R
    0x0002, // 2  L + R (stereo)         → L/R
    0x0002, // 3  (L+R) + (L−R) (sum/difference) → L/R
    0x0002, // 4  LT + RT (left/right total)     → L/R
    0x0003, // 5  C + L/R
    0x0012, // 6  L/R + Cs
    0x0013, // 7  C + L/R + Cs
    0x0006, // 8  L/R + Ls/Rs
    0x0007, // 9  C + L/R + Ls/Rs        (5.0; the LFE bit is added separately)
    0x0206, // 10 L/R + Ls/Rs + Lc/Rc
    0x0143, // 11 C + L/R + Lsr/Rsr + Oh
    0x0053, // 12 C + L/R + Cs + Lsr/Rsr
    0x0207, // 13 C + L/R + Ls/Rs + Lc/Rc
    0x0246, // 14 L/R + Ls/Rs + Lsr/Rsr + Lc/Rc
    0x0217, // 15 C + L/R + Ls/Rs + Cs + Lc/Rc
];

/// `ddts` ChannelLayout (16-bit speaker mask) for a core `AMODE`, plus LFE.
// `amode` must be 0..=15; parse_dts rejects the reserved 16..=63 first.
pub(crate) fn dts_channel_layout(amode: usize, lfe: bool) -> u16 {
    let mut m = DTS_AMODE_LAYOUT[amode];
    if lfe {
        m |= 0x0008;
    }
    m
}

// EXT_AUDIO_ID 2 (X96) with EXT_AUDIO set, bits 80-83: the core decodes at twice its rate
// (ETSI TS 102 114 V1.6.1 Table 5-11).
pub(crate) fn has_x96(frame: &[u8]) -> bool {
    (frame.windows(4).position(|w| w == [0x7F, 0xFE, 0x80, 0x01]))
        .and_then(|at| frame.get(at + 10))
        .is_some_and(|b| b & 0xF0 == 0x50)
}

#[cfg(test)]
#[path = "dts_core_tests.rs"]
pub(crate) mod tests;
