//! Writes MPEG audio Layer II frames, with and without a multichannel extension.

use crate::codec::mpegaudio::MPEG1_L2 as LAYER_II_KBPS;

// nbal per subband, from dist10 ("sb 0 0 nbal") independently of the parser.
const NBAL_AB: [u8; 30] = [
    4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2,
];
const NBAL_CD: [u8; 12] = [4, 4, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3];

// Bits per granule for base allocation 1 (dist10 "sb 1 3 5 1 0": one 5-bit code) or 2 ("0 2 7
// 3 3 2" = 3 x 3 bits in table a/b subbands 0-2, else "3 2 5 7 1 1" = one 7-bit code).
fn writer_granule_bits(table_ab: bool, sb: usize, alloc: u8) -> usize {
    match alloc {
        0 => 0,
        1 => 5,
        2 if table_ab && sb < 3 => 9,
        2 => 7,
        _ => unreachable!("writer only uses allocations 0..=2"),
    }
}

// 13818-3 §2.5.2.15 dyn_cross_mode rows, verbatim from the tables ('−' written '-').
const DYN_3_2: [&str; 15] = [
    "T2 T3 T4", "T2 T3 -", "T2 - T4", "- T3 T4", "T2 - -", "- T3 -", "- - T4", "- - -", "T2 T34 -",
    "T23 - T4", "T24 T3 -", "T23 - -", "T24 - -", "- T34 -", "T234 - -",
];
const DYN_3_1_2_2: [&str; 5] = ["T2 T3", "T2 -", "- T3", "- -", "T23 -"];
const DYN_3_0_2_1: [&str; 2] = ["T2", "-"];

/// One multichannel extension for the writer; field names follow §2.5.1.13/15.
#[derive(Clone, Copy)]
pub struct Mc {
    pub ext: bool,
    pub centre: u8,
    pub surround: u8,
    pub lfe: bool,
    pub n_ad_bytes: u8,
    pub tc: u8,
    pub tc_sbgr_select: bool,
    pub dyn_mode: Option<u8>,
    pub dyn_lr: bool,
    pub second_stereo: bool,
    pub prediction: bool,
    pub mc_alloc: u8,
}

/// 3/2 + LFE, everything in the base frame (ext '0').
pub const MC_3_2_LFE: Mc = Mc {
    ext: false,
    centre: 0b01,
    surround: 0b10,
    lfe: true,
    n_ad_bytes: 0,
    tc: 0,
    tc_sbgr_select: true,
    dyn_mode: None,
    dyn_lr: false,
    second_stereo: false,
    prediction: false,
    mc_alloc: 1,
};

/// A synthetic Layer II frame; `alloc` is written in every base subband and channel.
#[derive(Clone, Copy)]
pub struct Spec {
    pub id: u8,
    pub layer: u8,
    pub protection_bit: u8,
    pub bitrate_index: u8,
    pub fs: u8,
    pub mode: u8,
    pub mode_ext: u8,
    pub alloc: u8,
    pub scfsi: u8,
    pub mc: Option<Mc>,
    pub bad_frame_crc: bool,
    pub bad_mc_crc: bool,
}

/// 48 kHz, 256 kbit/s stereo, no CRC: table 3-B.2a (dist10 pick_table), sblimit 27.
pub const STEREO_256: Spec = Spec {
    id: 1,
    layer: 0b10,
    protection_bit: 1,
    bitrate_index: 0b1100,
    fs: 0b01,
    mode: 0b00,
    mode_ext: 0,
    alloc: 1,
    scfsi: 0,
    mc: None,
    bad_frame_crc: false,
    bad_mc_crc: false,
};

#[derive(Default)]
struct Writer {
    bits: Vec<u8>,
}

impl Writer {
    fn put(&mut self, v: u32, n: usize) {
        for i in (0..n).rev() {
            self.bits
                .push(v.checked_shr(i as u32).map_or(0, |b| (b & 1) as u8));
        }
    }
    fn set(&mut self, at: usize, v: u32, n: usize) {
        for i in 0..n {
            self.bits[at + i] = ((v >> (n - 1 - i)) & 1) as u8;
        }
    }
    // 11172-3 §2.4.3.1 CRC-16, G(X) = X16 + X15 + X2 + 1, register preset to all ones;
    // written here independently of the parser's.
    fn crc(&self, ranges: &[(usize, usize)]) -> u32 {
        let mut r: u32 = 0xFFFF;
        for &(a, b) in ranges {
            for &bit in &self.bits[a..b] {
                let fb = ((r >> 15) & 1) ^ u32::from(bit);
                r = (r << 1) & 0xFFFF;
                if fb == 1 {
                    r ^= 0x8005;
                }
            }
        }
        r
    }
    fn bytes(&self) -> Vec<u8> {
        self.bits
            .chunks(8)
            .map(|c| {
                c.iter()
                    .enumerate()
                    .fold(0u8, |a, (i, b)| a | (b << (7 - i)))
            })
            .collect()
    }
}

// (nmch, tc bits, dyn bits, dyn rows) per 13818-3 §2.5.2.15 A)-G), restated for the writer.
fn writer_config(mc: &Mc) -> (usize, usize, usize, &'static [&'static str]) {
    match (mc.centre != 0, mc.surround) {
        (true, 0b10) => (3, 3, 4, &DYN_3_2),
        (true, 0b01) => (2, 3, 3, &DYN_3_1_2_2),
        (true, 0b00) => (1, 2, 1, &DYN_3_0_2_1),
        (true, _) => (3, 2, 1, &DYN_3_0_2_1),
        (false, 0b10) => (2, 2, 3, &DYN_3_1_2_2),
        (false, 0b01) => (1, 2, 1, &DYN_3_0_2_1),
        (false, 0b00) => (0, 0, 0, &[]),
        (false, _) => (2, 0, 0, &[]),
    }
}

// npred per §2.5.2.15 (2nd ed.): "3/2 6 4 4 4 2 2 2 0 2 2 2 0 0 0 0", "3/1 4 2 2 0 0",
// "3/0 2 0", "2/2 4 2 2 0 0", "2/1 2 0".
fn writer_npred(mc: &Mc, mode: usize) -> usize {
    let row: &[usize] = match (mc.centre != 0, mc.surround) {
        (true, 0b10) => &[6, 4, 4, 4, 2, 2, 2, 0, 2, 2, 2, 0, 0, 0, 0],
        (true, 0b01) | (false, 0b10) => &[4, 2, 2, 0, 0],
        (true, _) | (false, 0b01) => &[2, 0],
        _ => &[],
    };
    row.get(mode).copied().unwrap_or(0)
}

// The value transmission channel `t` (2..=4) holds in subband `sb`, and whether it is sent:
// '-' = not sent; a "Tij" term = copied from Ti; otherwise from Lo/Ro (the base, `base`).
fn writer_channel(
    mc: &Mc,
    rows: &[&str],
    mode: Option<u8>,
    t: usize,
    sb: usize,
    base: u8,
) -> (bool, u8) {
    if mc.centre == 0b11 && sb >= 12 && t == 2 {
        return (false, 0); // §2.5.2.13 centre '11': "subbands above subband 11 are not transmitted"
    }
    let r2 = if mc.centre != 0 { 4 } else { 3 };
    let dyn_rows_apply = mode.is_some() && !rows.is_empty();
    if mc.surround == 0b11 && mode.is_some() && mc.second_stereo && t == r2 {
        return (false, mc.mc_alloc); // dyn_second_stereo: R2 "copied from L2"
    }
    let mode = mode.unwrap_or(0) as usize;
    if !dyn_rows_apply || t - 2 >= rows[mode].split(' ').count() {
        return (true, mc.mc_alloc);
    }
    let cells: Vec<&str> = rows[mode].split(' ').collect();
    if cells[t - 2] != "-" {
        return (true, mc.mc_alloc);
    }
    let digit = char::from(b'0' + t as u8);
    let copied = cells.iter().any(|c| c.len() > 2 && c[2..].contains(digit));
    (false, if copied { mc.mc_alloc } else { base })
}

/// Writes `s` per 11172-3 §2.4.1.6 and 13818-3 §2.5.1.3/13/14/15/17; returns the frame and the
/// bit offset of each field (for truncation tests). The frame is padded to its §2.4.3.1 size.
pub fn write(s: Spec) -> (Vec<u8>, Vec<(&'static str, usize)>) {
    write_with_dyn_modes(s, None)
}

pub(crate) fn write_with_dyn_modes(
    s: Spec,
    dyn_modes: Option<[u8; 12]>,
) -> (Vec<u8>, Vec<(&'static str, usize)>) {
    let mut w = Writer::default();
    let mut at = Vec::new();
    w.put(0xFFF, 12);
    w.put(u32::from(s.id), 1);
    w.put(u32::from(s.layer), 2);
    w.put(u32::from(s.protection_bit), 1);
    w.put(u32::from(s.bitrate_index), 4);
    w.put(u32::from(s.fs), 2);
    w.put(0, 2); // padding_bit, private_bit
    w.put(u32::from(s.mode), 2);
    w.put(u32::from(s.mode_ext), 2);
    w.put(0, 4); // copyright, original/home, emphasis
    if s.fs == 0b11 || s.bitrate_index == 15 || s.bitrate_index == 0 || s.layer != 0b10 {
        return (w.bytes(), at); // no Layer II body is defined for these
    }
    let crc_at = w.bits.len();
    if s.protection_bit == 0 {
        at.push(("crc_check", crc_at));
        w.put(0, 16);
    }
    let kbps = LAYER_II_KBPS[s.bitrate_index as usize];
    let nch = if s.mode == 0b11 { 1 } else { 2 };
    let hz = [44_100, 48_000, 32_000][s.fs as usize];
    let per_ch = kbps / nch as u32;
    let (table_ab, sblimit) = if (hz == 48_000 && per_ch >= 56) || (56..=80).contains(&per_ch) {
        (true, 27)
    } else if hz != 48_000 && per_ch >= 96 {
        (true, 30)
    } else if hz != 32_000 && per_ch <= 48 {
        (false, 8)
    } else {
        (false, 12)
    };
    let nbal = |sb: usize| if table_ab { NBAL_AB[sb] } else { NBAL_CD[sb] };
    let bound = if s.mode == 0b01 {
        (4 * (s.mode_ext as usize + 1)).min(sblimit)
    } else {
        sblimit
    };
    let audio_start = w.bits.len();
    at.push(("allocation", audio_start));
    for sb in 0..sblimit {
        for _ in 0..if sb < bound { nch } else { 1 } {
            w.put(u32::from(s.alloc), nbal(sb) as usize);
        }
    }
    if s.alloc != 0 {
        at.push(("scfsi", w.bits.len()));
        for _ in 0..sblimit * nch {
            w.put(u32::from(s.scfsi), 2);
        }
    }
    if s.protection_bit == 0 {
        let crc = w.crc(&[(16, 32), (audio_start, w.bits.len())]);
        w.set(crc_at, crc ^ u32::from(s.bad_frame_crc), 16);
    }
    if s.alloc != 0 {
        at.push(("scalefactor", w.bits.len()));
        let per = match s.scfsi {
            0 => 3,
            2 => 1,
            _ => 2,
        };
        w.put(0, sblimit * nch * per * 6);
    }
    let granule: usize = (0..sblimit)
        .map(|sb| (if sb < bound { nch } else { 1 }) * writer_granule_bits(table_ab, sb, s.alloc))
        .sum();
    if granule > 0 {
        at.push(("samples", w.bits.len()));
        w.put(0, 12 * granule);
    }
    if let Some(mc) = s.mc {
        let dyn_modes = dyn_modes.or_else(|| mc.dyn_mode.map(|mode| [mode; 12]));
        let mc_start = w.bits.len();
        at.push(("ext_bit_stream_present", mc_start));
        w.put(u32::from(mc.ext), 1);
        if mc.ext {
            at.push(("n_ad_bytes", w.bits.len()));
            w.put(u32::from(mc.n_ad_bytes), 8);
        }
        at.push(("centre", w.bits.len()));
        w.put(u32::from(mc.centre), 2);
        at.push(("surround", w.bits.len()));
        w.put(u32::from(mc.surround), 2);
        at.push(("lfe", w.bits.len()));
        w.put(u32::from(mc.lfe), 1);
        at.push(("mc_header", w.bits.len()));
        w.put(0, 10); // audio_mix .. copyright_identification_start
        let mc_crc_at = w.bits.len();
        at.push(("mc_crc_check", mc_crc_at));
        w.put(0, 16);
        let (nmch, tc_bits, dyn_bits, rows) = writer_config(&mc);
        at.push(("tc_sbgr_select", w.bits.len()));
        w.put(u32::from(mc.tc_sbgr_select), 1);
        w.put(u32::from(dyn_modes.is_some()), 1);
        w.put(u32::from(mc.prediction), 1);
        if tc_bits > 0 {
            at.push(("tc_allocation", w.bits.len()));
        }
        for _ in 0..if mc.tc_sbgr_select { 1 } else { 12 } {
            w.put(u32::from(mc.tc), tc_bits);
        }
        if let Some(modes) = dyn_modes {
            at.push(("dyn_cross_LR", w.bits.len()));
            w.put(u32::from(mc.dyn_lr), 1);
            for mode in modes {
                w.put(u32::from(mode), dyn_bits);
                if mc.surround == 0b11 {
                    w.put(u32::from(mc.second_stereo), 1);
                }
            }
        }
        if mc.prediction {
            at.push(("mc_prediction", w.bits.len()));
            for group in 0..8 {
                w.put(1, 1);
                let mode = dyn_modes.map_or(0, |modes| modes[group]);
                w.put(0, 2 * writer_npred(&mc, mode as usize));
            }
        }
        if mc.lfe {
            at.push(("lfe_allocation", w.bits.len()));
            w.put(0, 4);
        }
        let msblimit = if hz == 48_000 { 27 } else { 30 };
        let mut scfsi = 0;
        let alloc_at = w.bits.len();
        for (sb, &nbal) in NBAL_AB.iter().enumerate().take(msblimit) {
            // §2.5.2.15: groups 0..7 each span one subband, then 8..9, 10..11,
            // 12..15 and 16..31. Keep this independent of the parser's sbgr().
            let group = match sb {
                0..=7 => sb,
                8..=9 => 8,
                10..=11 => 9,
                12..=15 => 10,
                _ => 11,
            };
            for t in 2..2 + nmch {
                let base = if sb < sblimit { s.alloc } else { 0 };
                let (sent, value) =
                    writer_channel(&mc, rows, dyn_modes.map(|modes| modes[group]), t, sb, base);
                if sent {
                    w.put(u32::from(value), nbal as usize);
                }
                scfsi += usize::from(value != 0);
            }
        }
        if w.bits.len() > alloc_at {
            at.push(("mc allocation", alloc_at));
        }
        if scfsi > 0 {
            at.push(("mc scfsi", w.bits.len()));
            w.put(0, 2 * scfsi);
        }
        let crc = w.crc(&[(mc_start, mc_crc_at), (mc_crc_at + 16, w.bits.len())]);
        w.set(mc_crc_at, crc ^ u32::from(s.bad_mc_crc), 16);
    }
    let frame_bits = 8 * (144_000 * kbps as usize / hz);
    assert!(w.bits.len() <= frame_bits, "content overflows the frame");
    w.bits.resize(frame_bits, 0);
    (w.bytes(), at)
}
