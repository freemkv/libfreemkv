//! What a whole Dolby Digital or Dolby Digital Plus access unit says of itself: its channels,
//! rate and dependent substreams, as a container describes them.

use super::ac3::{ACMOD_CHANNELS, EAC3_REDUCED_RATES, acmod_lfeon, find_ac3_sync, syncframe_size};
use super::startcode::BitReader;

/// AC-3 / E-AC-3 sample rates indexed by `fscod` (byte-4 bits 7-6).
const FSCOD_RATES: [u32; 3] = [48_000, 44_100, 32_000];
/// Lowest `bsid` that is Annex-E (E-AC-3); 8 is AC-3, 9/10 are Annex D.
pub const EAC3_MIN_BSID: u8 = 11;
/// Width of the `dec3` `data_rate` field in bits (ETSI TS 102 366 Annex F.6.1).
pub const DEC3_DATA_RATE_BITS: u32 = 13;
/// Largest data rate the 13-bit `dec3` `data_rate` field can express, in kbit/s.
pub const DEC3_MAX_DATA_RATE_KBPS: u16 = (1 << DEC3_DATA_RATE_BITS) - 1;

/// Decoded (E-)AC-3 stream parameters needed for the `dac3`/`dec3` config box
/// and the audio sample entry.
pub struct DolbyConfig {
    /// Sample rate code.
    pub fscod: u8,
    /// Bit stream identification: up to 10 is AC-3, above it E-AC-3.
    pub bsid: u8,
    /// Kind of service (main, commentary, ...).
    pub bsmod: u8,
    /// Channel mode of the first substream, without the LFE channel.
    pub acmod: u8,
    /// The first substream has an LFE channel.
    pub lfeon: bool,
    /// AC-3 only: `bit_rate_code` (= `frmsizecod >> 1`). Unused for E-AC-3.
    pub bit_rate_code: u8,
    /// Nominal data rate in kbps for `dec3`: E-AC-3, or an AC-3 core with dependent substreams.
    /// 0 for plain AC-3.
    pub data_rate_kbps: u16,
    /// Sample rate in Hz.
    pub sample_rate: u32,
    /// Channels of the whole access unit, LFE included.
    pub channels: u16,
    /// E-AC-3 dependent substreams in the access unit, and their `chan_loc` bits.
    pub num_dep_sub: u8,
    /// Channels that the dependent substreams add, as `dec3` states them.
    pub chan_loc: u16,
}

impl DolbyConfig {
    fn channel_count(acmod: u8, lfeon: bool) -> u16 {
        ACMOD_CHANNELS[acmod as usize] as u16 + lfeon as u16
    }
}

/// Parse the first (E-)AC-3 frame starting at the 0x0B77 syncword. Returns
/// `None` if the frame is too short, has no syncword or states a reserved sample rate.
pub fn parse_dolby(frame: &[u8]) -> Option<DolbyConfig> {
    let f = &frame[find_ac3_sync(frame)?..];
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

    let (acmod, lfeon) = acmod_lfeon(f)?;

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
    let data_rate_kbps = (frame_bytes * 8 * sample_rate as u64 / samples / 1000) as u16;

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

/// (sample rate, audio blocks) of an E-AC-3 syncframe of at least 5 bytes.
pub fn eac3_rate_blocks(f: &[u8]) -> Option<(u32, u32)> {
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
    syncframe_size(f, (f[5] >> 3) & 0x1F)
}

// The `chanmap` of a dependent substream, after bsid, dialnorm and compr (A/52 E.1.2.2), if it
// has one.
fn dependent_chanmap(f: &[u8]) -> Option<u16> {
    // The last bit read is the 90th; a cut frame reads as zeros.
    let mut head = [0u8; 12];
    let n = f.len().min(head.len());
    head[..n].copy_from_slice(&f[..n]);
    read_chanmap(&head)
}

fn read_chanmap(f: &[u8]) -> Option<u16> {
    let mut r = BitReader::new(f);
    r.skip_bits(45 + 5)?; // dialnorm
    if r.read_bit()? == 1 {
        r.skip_bits(8)?; // compr
    }
    if (f[4] >> 1) & 0x07 == 0 {
        r.skip_bits(5)?; // dialnorm2
        if r.read_bit()? == 1 {
            r.skip_bits(8)?; // compr2
        }
    }
    if r.read_bit()? == 0 {
        return None;
    }
    Some(r.read_bits(16)? as u16)
}

// The `chan_loc` bits of a `chanmap`: its flags 5..=12 are bits 0..=7; LFE2 (flag 14) is bit 8.
fn chanmap_loc(m: u16) -> u16 {
    let loc = (0..8u32).fold(0u16, |a, j| a | (((m >> (10 - j)) & 1) << j));
    loc | ((m & 2) << 7)
}

// The locations `acmod` and `lfeon` name, as a `chanmap` (flag 0, the left channel, is the top
// bit). A lone surround channel is Cs.
fn acmod_chanmap(acmod: u8, lfeon: bool) -> u16 {
    const MAPS: [u16; 8] = [
        0xA000, 0x4000, 0xA000, 0xE000, 0xA100, 0xE100, 0xB800, 0xF800,
    ];
    MAPS[usize::from(acmod & 7)] | u16::from(lfeon)
}

// Channels a `chanmap` names.
fn chanmap_channels(m: u16) -> u16 {
    // Flags 5, 6, 9, 10, 11 and 13 are pairs: Lc/Rc, Lrs/Rrs, Lsd/Rsd, Lw/Rw, Lvh/Rvh, Lts/Rts.
    const PAIRS: u16 = 0x0674;
    (m.count_ones() + (m & PAIRS).count_ones()) as u16
}

// `bsmod` of an independent substream, behind the mixing metadata (ETSI TS 102 366 V1.4.1
// E.1.2.2). 0 (complete main) without the informational metadata, or when the frame ends first.
fn eac3_bsmod(f: &[u8]) -> u8 {
    mixed_bsmod(f).unwrap_or(0)
}

// Skips an optional field: a flag bit, then `n` bits when it is set.
fn skip_if_set(r: &mut BitReader, n: u32) -> Option<()> {
    if r.read_bit()? == 1 {
        r.skip_bits(n)?;
    }
    Some(())
}

fn mixed_bsmod(f: &[u8]) -> Option<u8> {
    let (strmtyp, acmod, lfeon) = (f[2] >> 6, (f[4] >> 1) & 7, f[4] & 1 == 1);
    if strmtyp == 1 {
        return None;
    }
    let blocks = eac3_rate_blocks(f).map_or(6, |(_, b)| b);
    let programs = if acmod == 0 { 2 } else { 1 };
    let mut r = BitReader::new(f);
    r.skip_bits(45)?;
    for _ in 0..programs {
        r.skip_bits(5)?; // dialnorm
        skip_if_set(&mut r, 8)?; // compr
    }
    if r.read_bit()? == 1 {
        if acmod > 2 {
            r.skip_bits(2)?; // dmixmod
            if acmod & 1 != 0 {
                r.skip_bits(6)?; // centre levels
            }
            if acmod & 4 != 0 {
                r.skip_bits(6)?; // surround levels
            }
        }
        if lfeon {
            skip_if_set(&mut r, 5)?; // LFE level
        }
        if strmtyp == 0 {
            for _ in 0..programs {
                skip_if_set(&mut r, 6)?; // pgmscl
            }
            skip_if_set(&mut r, 6)?; // extpgmscl
            match r.read_bits(2)? {
                1 => r.skip_bits(5)?,
                2 => r.skip_bits(12)?,
                // Sources disagree on this field's length: the default stands.
                3 => return None,
                _ => {}
            }
            if acmod < 2 {
                for _ in 0..programs {
                    skip_if_set(&mut r, 14)?; // pan
                }
            }
            if r.read_bit()? == 1 {
                if blocks == 1 {
                    r.skip_bits(5)?;
                } else {
                    for _ in 0..blocks {
                        skip_if_set(&mut r, 5)?;
                    }
                }
            }
        }
    }
    if r.read_bit()? == 1 {
        Some(r.read_bits(3)? as u8)
    } else {
        None
    }
}

/// Channels a `dec3` `chan_loc` adds: each pair bit 2, each single and LFE2 1.
pub fn chan_loc_channels(loc: u16) -> u16 {
    // LSB first: Lc/Rc, Lrs/Rrs, Cs, Ts, Lsd/Rsd, Lw/Rw, Lvh/Rvh, Cvh, LFE2.
    const PAIRS: u16 = 0b0_0111_0011;
    (loc & PAIRS).count_ones() as u16 * 2 + (loc & !PAIRS & 0x1FF).count_ones() as u16
}

/// Channels of a whole AC-3 or E-AC-3 access unit, dependent substreams included.
pub fn dolby_channels(au: &[u8]) -> Option<u8> {
    parse_frame_set(au).and_then(|c| u8::try_from(c.channels).ok())
}

/// Describe a whole access unit: the first syncframe plus the dependent substreams after it.
pub fn parse_frame_set(frame: &[u8]) -> Option<DolbyConfig> {
    let mut c = parse_dolby(frame)?;
    let first = &frame[find_ac3_sync(frame)?..];
    let mut total = syncframe_bytes(first);
    if total == 0 {
        return Some(c);
    }
    let mut map = acmod_chanmap(c.acmod, c.lfeon);
    // Stops at the next independent substream: a following frame set or second programme.
    while let Some(f) = first.get(total..) {
        let size = syncframe_bytes(f);
        if size == 0 || (f[5] >> 3) & 0x1F < EAC3_MIN_BSID || f[2] >> 6 != 1 {
            break;
        }
        c.num_dep_sub = (c.num_dep_sub + 1).min(15);
        let own = dependent_chanmap(f);
        c.chan_loc |= own.map_or(0, chanmap_loc);
        // Without a `chanmap` its own coding mode names its channels.
        map |= own.unwrap_or_else(|| acmod_chanmap(f[4] >> 1, f[4] & 1 == 1));
        total += size;
    }
    if c.num_dep_sub > 0 {
        // The substreams may repeat the base's channels, so each location counts once.
        c.channels = chanmap_channels(map);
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
mod tests;
