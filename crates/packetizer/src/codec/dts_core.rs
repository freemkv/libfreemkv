//! What the core header of a DTS access unit says of itself, as a container describes it.

use super::dts::{
    DTS_AMODE_CHANNELS, DTS_CORE_SR_VALID, DTS_CORE_SYNC, DTS_HD_EXT_SYNC, dts_core_frame_size,
    dts_core_samples,
};
use titles::Codec;

// The XLL (lossless) sync word inside an extension substream.
const DTS_XLL_SYNC: [u8; 4] = [0x41, 0xA2, 0x95, 0x47];

/// Which DTS-HD variant an access unit is: lossless with an XLL component, else high
/// resolution when an extension follows a core. `None` when neither shows.
pub fn dts_hd_codec(au: &[u8]) -> Option<Codec> {
    let core = parse_dts(au);
    let body = match &core {
        Some(c) => au.get(c.core_size as usize..)?,
        None => au,
    };
    let at = body.windows(4).position(|w| w == DTS_HD_EXT_SYNC)?;
    if body[at..].windows(4).any(|w| w == DTS_XLL_SYNC) {
        Some(Codec::DtsHdMa)
    } else {
        core.map(|_| Codec::DtsHdHr)
    }
}

/// Decoded DTS core parameters needed for the `ddts` box.
pub struct DtsConfig {
    /// Sample rate of the core in Hz.
    pub sample_rate: u32,
    /// Channels of the core, LFE included.
    pub channels: u16,
    /// Channel arrangement code of the core.
    pub amode: u8,
    /// The core has an LFE channel.
    pub lfe: bool,
    /// Size of the core frame in bytes.
    pub core_size: u32,
    /// Samples per frame ((NBLKS+1)·32).
    pub frame_samples: u32,
    /// Whether a DTS-HD extension substream follows the core.
    pub has_extension: bool,
    /// Speaker mask of the core, as `ddts` states it.
    pub channel_layout: u16,
}

/// Parse the DTS core header (ETSI TS 102 114 §5.3.1), starting at the
/// 0x7FFE8001 big-endian core sync. `None` for a frame that is too short, has no
/// sync, or holds a reserved sample rate or channel arrangement.
pub fn parse_dts(frame: &[u8]) -> Option<DtsConfig> {
    let start = frame.windows(4).position(|w| w == DTS_CORE_SYNC)?;
    let f = &frame[start..];
    if f.len() < 11 {
        return None;
    }
    // Bit fields after the 32-bit sync (MSB-first):
    // FTYPE1 SHORT5 CPF1 NBLKS7 FSIZE14 AMODE6 SFREQ4 RATE5 ...
    let core_size = dts_core_frame_size(f);
    let amode = (((f[7] & 0x0F) << 2) | ((f[8] >> 6) & 0x03)) as usize;
    let sfreq = ((f[8] >> 2) & 0x0F) as usize;
    // LFF is 2 bits at bit offset 85 → byte10 bits 2-1.
    let lff = (f[10] >> 1) & 0x03;
    let lfe = lff == 1 || lff == 2;

    let sample_rate = DTS_CORE_SR_VALID[sfreq];
    if sample_rate == 0 {
        return None;
    }
    // AMODE is a 6-bit field, so 16..=63 are reachable but RESERVED (ETSI TS 102 114) —
    // no channel count or speaker mask is known for them. Refuse rather than guess.
    let base_ch = *DTS_AMODE_CHANNELS.get(amode)?;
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
    let has_extension = f
        .windows(4)
        .skip(core_size.min(f.len()))
        .any(|w| w == DTS_HD_EXT_SYNC);

    Some(DtsConfig {
        sample_rate,
        channels,
        amode: amode as u8,
        lfe,
        core_size: core_size as u32,
        frame_samples: dts_core_samples(f),
        has_extension,
        channel_layout,
    })
}

// `ddts` ChannelLayout speaker mask per core AMODE (bit0=C, bit1=L/R,... bit15=Lhr/Rhr; paired
// bits = two speakers). Must stay consistent with DTS_AMODE_CHANNELS.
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
/// `amode` must be 0..=15; parse_dts rejects the reserved 16..=63 first.
pub fn dts_channel_layout(amode: usize, lfe: bool) -> u16 {
    let mut m = DTS_AMODE_LAYOUT[amode];
    if lfe {
        m |= 0x0008;
    }
    m
}

/// EXT_AUDIO_ID 2 (X96) with EXT_AUDIO set, bits 80-83: the core decodes at twice its rate
/// (ETSI TS 102 114 V1.6.1 Table 5-11).
pub fn has_x96(frame: &[u8]) -> bool {
    (frame.windows(4).position(|w| w == DTS_CORE_SYNC))
        .and_then(|at| frame.get(at + 10))
        .is_some_and(|b| b & 0xF0 == 0x50)
}

#[cfg(test)]
#[path = "dts_core_tests.rs"]
mod tests;
