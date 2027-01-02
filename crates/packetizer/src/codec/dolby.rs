//! What a whole Dolby Digital or Dolby Digital Plus access unit says of itself: its channels,
//! rate and dependent substreams, as a container describes them.

use super::ac3::{ACMOD_CHANNELS, EAC3_REDUCED_RATES, ac3_frame_size, eac3_frame_size};

/// AC-3 / E-AC-3 sample rates indexed by `fscod` (byte-4 bits 7-6).
const FSCOD_RATES: [u32; 3] = [48_000, 44_100, 32_000];
// Lowest `bsid` that is Annex-E (E-AC-3); 8 is AC-3, 9/10 are Annex D.
pub(crate) const EAC3_MIN_BSID: u8 = 11;
/// Width of the `dec3` `data_rate` field in bits (ETSI TS 102 366 Annex F.6.1).
pub(crate) const DEC3_DATA_RATE_BITS: u32 = 13;
/// Largest data rate the 13-bit `dec3` `data_rate` field can express, in kbit/s.
pub(crate) const DEC3_MAX_DATA_RATE_KBPS: u16 = (1 << DEC3_DATA_RATE_BITS) - 1;

/// A big-endian MSB-first bit reader over a byte slice.
struct BitReader<'a> {
    data: &'a [u8],
    bit: usize,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, bit: 0 }
    }
    fn skip(&mut self, n: usize) {
        self.bit += n;
    }
    // Skip an optional field: a flag bit, then `n` bits when it is set.
    fn skip_if_set(&mut self, n: usize) {
        if self.read(1) == 1 {
            self.skip(n);
        }
    }
    // Read `n` bits (n <= 32). Returns 0 past end of data (callers pre-check len).
    fn read(&mut self, n: usize) -> u32 {
        let mut v = 0u32;
        for _ in 0..n {
            let byte = self.data.get(self.bit / 8).copied().unwrap_or(0);
            let shift = 7 - (self.bit % 8);
            v = (v << 1) | ((byte >> shift) & 1) as u32;
            self.bit += 1;
        }
        v
    }
}

/// Decoded (E-)AC-3 stream parameters needed for the `dac3`/`dec3` config box
/// and the audio sample entry.
pub(crate) struct DolbyConfig {
    pub fscod: u8,
    pub bsid: u8,
    pub bsmod: u8,
    pub acmod: u8,
    pub lfeon: bool,
    /// AC-3 only: `bit_rate_code` (= `frmsizecod >> 1`). Unused for E-AC-3.
    pub bit_rate_code: u8,
    /// Nominal data rate in kbps for `dec3`: E-AC-3, or an AC-3 core with dependent substreams.
    /// 0 for plain AC-3.
    pub data_rate_kbps: u16,
    pub sample_rate: u32,
    pub channels: u16,
    /// E-AC-3 dependent substreams in the access unit, and their `chan_loc` bits.
    pub num_dep_sub: u8,
    pub chan_loc: u16,
}

impl DolbyConfig {
    fn channel_count(acmod: u8, lfeon: bool) -> u16 {
        ACMOD_CHANNELS[acmod as usize] as u16 + lfeon as u16
    }
}

/// Parse the first (E-)AC-3 frame starting at the 0x0B77 syncword. Returns
/// `None` if the frame is too short or the syncword is absent.
pub(crate) fn parse_dolby(frame: &[u8]) -> Option<DolbyConfig> {
    let start =
        (0..frame.len().saturating_sub(1)).find(|&i| frame[i] == 0x0B && frame[i + 1] == 0x77)?;
    let f = &frame[start..];
    if f.len() < 6 {
        return None;
    }
    // bsid lives in byte 5 bits 7-3 for both AC-3 and E-AC-3.
    let bsid = (f[5] >> 3) & 0x1F;
    if bsid >= EAC3_MIN_BSID {
        parse_eac3(f)
    } else {
        parse_ac3(f)
    }
}

/// Legacy AC-3 (A/52 §5.3.2): syncword | crc(16) | fscod(2) frmsizecod(6) |
/// bsid(5) bsmod(3) | acmod(3) …optional… lfeon.
fn parse_ac3(f: &[u8]) -> Option<DolbyConfig> {
    if f.len() < 8 {
        return None;
    }
    let fscod = (f[4] >> 6) & 0x03;
    let frmsizecod = f[4] & 0x3F;
    let bsid = (f[5] >> 3) & 0x1F;
    let bsmod = f[5] & 0x07;

    // acmod + trailing optional 2-bit fields, then lfeon (byte 6 onward).
    let mut r = BitReader::new(f);
    r.bit = 6 * 8;
    let acmod = r.read(3) as u8;
    if (acmod & 0x1) != 0 && acmod != 0x1 {
        r.skip(2); // cmixlev
    }
    if (acmod & 0x4) != 0 {
        r.skip(2); // surmixlev
    }
    if acmod == 0x2 {
        r.skip(2); // dsurmod
    }
    let lfeon = r.read(1) == 1;

    Some(DolbyConfig {
        fscod,
        bsid,
        bsmod,
        acmod,
        lfeon,
        bit_rate_code: frmsizecod >> 1,
        data_rate_kbps: 0,
        sample_rate: *FSCOD_RATES.get(fscod as usize)?,
        channels: DolbyConfig::channel_count(acmod, lfeon),
        num_dep_sub: 0,
        chan_loc: 0,
    })
}

/// E-AC-3 (A/52 Annex E BSI): syncword | strmtyp(2) substreamid(3) frmsiz(11) |
/// fscod(2) numblkscod(2) acmod(3) lfeon(1) | bsid(5) …
fn parse_eac3(f: &[u8]) -> Option<DolbyConfig> {
    if f.len() < 6 {
        return None;
    }
    let frmsiz = (((f[2] & 0x07) as u32) << 8) | f[3] as u32; // words minus one
    let fscod = (f[4] >> 6) & 0x03;
    let acmod = (f[4] >> 1) & 0x07;
    let lfeon = (f[4] & 0x01) == 1;
    let bsid = (f[5] >> 3) & 0x1F;

    let (sample_rate, blocks) = eac3_rate_blocks(f)?;
    // Nominal data rate (kbps): frame is (frmsiz+1) 16-bit words per (blocks·256)
    // samples at sample_rate. rate = bytes·8·sr / samples / 1000.
    let frame_bytes = (frmsiz as u64 + 1) * 2;
    let samples = blocks as u64 * 256;
    let data_rate_kbps = (frame_bytes * 8 * sample_rate as u64)
        .checked_div(samples)
        .map_or(0, |r| (r / 1000) as u16);

    Some(DolbyConfig {
        fscod,
        bsid,
        bsmod: eac3_bsmod(f),
        acmod,
        lfeon,
        bit_rate_code: 0,
        data_rate_kbps,
        sample_rate,
        channels: DolbyConfig::channel_count(acmod, lfeon),
        num_dep_sub: 0,
        chan_loc: 0,
    })
}

// (sample rate, audio blocks) of an E-AC-3 syncframe of at least 5 bytes.
pub(crate) fn eac3_rate_blocks(f: &[u8]) -> Option<(u32, u32)> {
    let fscod = (f[4] >> 6) & 0x03;
    // `fscod2` shares these bits with `numblkscod` when fscod == 3.
    let code = usize::from((f[4] >> 4) & 0x03);
    if fscod == 0x03 {
        // fscod2 3 is reserved; a reduced-rate frame always has 6 blocks.
        (code != 0x03).then(|| (EAC3_REDUCED_RATES[code], 6))
    } else {
        Some((FSCOD_RATES[usize::from(fscod)], [1, 2, 3, 6][code]))
    }
}

// Length of the (E-)AC-3 syncframe at the start of `f`, 0 when there is none.
fn syncframe_bytes(f: &[u8]) -> usize {
    if f.len() < 6 || f[0] != 0x0B || f[1] != 0x77 {
        return 0;
    }
    if (f[5] >> 3) & 0x1F >= EAC3_MIN_BSID {
        eac3_frame_size(f)
    } else {
        ac3_frame_size(f)
    }
}

// `chan_loc` of a dependent substream: its `chanmap`, after bsid, dialnorm and compr
// (A/52 E.1.2.2). 0 without one: no location beyond the base.
fn dependent_chan_loc(f: &[u8]) -> u16 {
    let mut r = BitReader::new(f);
    r.bit = 45;
    r.skip(5); // dialnorm
    if r.read(1) == 1 {
        r.skip(8); // compr
    }
    if (f[4] >> 1) & 0x07 == 0 {
        r.skip(5); // dialnorm2
        if r.read(1) == 1 {
            r.skip(8); // compr2
        }
    }
    if r.read(1) == 0 {
        return 0;
    }
    let m = r.read(16);
    // chanmap flags 5..=12 are chan_loc bits 0..=7; LFE2 (flag 14) is bit 8.
    let loc = (0..8u32).fold(0u32, |a, j| a | (((m >> (10 - j)) & 1) << j));
    (loc | ((m & 2) << 7)) as u16
}

// `bsmod` of an independent substream, behind the mixing metadata (ETSI TS 102 366 V1.4.1
// E.1.2.2). 0 (complete main) without the informational metadata, or when the frame ends first.
fn eac3_bsmod(f: &[u8]) -> u8 {
    let (strmtyp, acmod, lfeon) = (f[2] >> 6, (f[4] >> 1) & 7, f[4] & 1 == 1);
    if strmtyp == 1 {
        return 0;
    }
    let blocks = eac3_rate_blocks(f).map_or(6, |(_, b)| b);
    let programs = if acmod == 0 { 2 } else { 1 };
    let mut r = BitReader::new(f);
    r.bit = 45;
    for _ in 0..programs {
        r.skip(5); // dialnorm
        r.skip_if_set(8); // compr
    }
    if r.read(1) == 1 {
        if acmod > 2 {
            r.skip(2); // dmixmod
            if acmod & 1 != 0 {
                r.skip(6); // centre levels
            }
            if acmod & 4 != 0 {
                r.skip(6); // surround levels
            }
        }
        if lfeon {
            r.skip_if_set(5); // LFE level
        }
        if strmtyp == 0 {
            for _ in 0..programs {
                r.skip_if_set(6); // pgmscl
            }
            r.skip_if_set(6); // extpgmscl
            match r.read(2) {
                1 => r.skip(5),
                2 => r.skip(12),
                // Sources disagree on this field's length: the default stands.
                3 => return 0,
                _ => {}
            }
            if acmod < 2 {
                for _ in 0..programs {
                    r.skip_if_set(14); // pan
                }
            }
            if r.read(1) == 1 {
                if blocks == 1 {
                    r.skip(5);
                } else {
                    for _ in 0..blocks {
                        r.skip_if_set(5);
                    }
                }
            }
        }
    }
    let bsmod = if r.read(1) == 1 { r.read(3) as u8 } else { 0 };
    if r.bit > f.len() * 8 { 0 } else { bsmod }
}

/// Channels a `dec3` `chan_loc` adds: each pair bit 2, each single and LFE2 1.
pub(crate) fn chan_loc_channels(loc: u16) -> u16 {
    // LSB first: Lc/Rc, Lrs/Rrs, Cs, Ts, Lsd/Rsd, Lw/Rw, Lvh/Rvh, Cvh, LFE2.
    const PAIRS: u16 = 0b0_0111_0011;
    (loc & PAIRS).count_ones() as u16 * 2 + (loc & !PAIRS & 0x1FF).count_ones() as u16
}

/// Channels of a whole AC-3 or E-AC-3 access unit, dependent substreams included.
pub(crate) fn dolby_channels(au: &[u8]) -> Option<u8> {
    parse_frame_set(au).and_then(|c| u8::try_from(c.channels).ok())
}

// Describe a whole access unit: the first syncframe plus the dependent substreams after it.
pub(crate) fn parse_frame_set(frame: &[u8]) -> Option<DolbyConfig> {
    let mut c = parse_dolby(frame)?;
    let start = frame.windows(2).position(|w| w == [0x0B, 0x77])?;
    let first = &frame[start..];
    let mut total = syncframe_bytes(first);
    if total == 0 {
        return Some(c);
    }
    // Stops at the next independent substream: a following frame set or second programme.
    while let Some(f) = first.get(total..) {
        let size = syncframe_bytes(f);
        if size == 0 || (f[5] >> 3) & 0x1F < EAC3_MIN_BSID || f[2] >> 6 != 1 {
            break;
        }
        c.num_dep_sub = (c.num_dep_sub + 1).min(15);
        c.chan_loc |= dependent_chan_loc(f);
        total += size;
    }
    if c.num_dep_sub > 0 {
        c.channels += chan_loc_channels(c.chan_loc);
        let samples = if c.bsid < EAC3_MIN_BSID {
            1536
        } else {
            u64::from(eac3_rate_blocks(first)?.1) * 256
        };
        let kbps = total as u64 * 8 * u64::from(c.sample_rate) / samples / 1000;
        c.data_rate_kbps = kbps.min(u64::from(DEC3_MAX_DATA_RATE_KBPS)) as u16;
    }
    Some(c)
}

#[cfg(test)]
#[path = "dolby_tests.rs"]
pub(crate) mod tests;
