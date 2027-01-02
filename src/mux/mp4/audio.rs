//! MP4 audio sample entries and codec-config boxes for the `mp4://` muxer.
//!
//! Covers codecs that map cleanly into MP4: **AC-3** (`ac-3` + `dac3`),
//! **E-AC-3 / Dolby Digital Plus** (`ec-3` + `dec3`; Atmos JOC data passes through but
//! `dec3` does not declare it), **DTS / DTS-HD** (`dtsc`/`dtsh` + `ddts`, core described,
//! whole access units passed through so an HD decoder finds the extension), and AAC / MPEG-1/2
//! audio (`mp4a` + `esds`). Config boxes
//! are derived from the first audio frame's bitstream (ISO/IEC 14496-12
//! amendments; ETSI TS 102 366 / 102 114). Codecs with no clean MP4 mapping
//! (TrueHD, LPCM, bitmap subtitles) are excluded by the fit oracle.

use super::boxes::bx;
use crate::disc::Codec;
use crate::mux::codec::dolby::{
    DEC3_DATA_RATE_BITS, DEC3_MAX_DATA_RATE_KBPS, DolbyConfig, EAC3_MIN_BSID, eac3_rate_blocks,
    parse_frame_set,
};
use crate::mux::codec::dts_core::{DtsConfig, has_x96, parse_dts};

/// The `dac3` config box (ETSI TS 102 366 Annex F.4): 24 bits —
/// fscod(2) bsid(5) bsmod(3) acmod(3) lfeon(1) bit_rate_code(5) reserved(5).
pub(super) fn dac3_box(c: &DolbyConfig) -> Vec<u8> {
    let mut v: u32 = 0;
    let mut push = |val: u32, bits: u32| v = (v << bits) | (val & ((1 << bits) - 1));
    push(c.fscod as u32, 2);
    push(c.bsid as u32, 5);
    push(c.bsmod as u32, 3);
    push(c.acmod as u32, 3);
    push(c.lfeon as u32, 1);
    push(c.bit_rate_code as u32, 5);
    push(0, 5); // reserved
    // 24 bits → the top 3 bytes of the big-endian u32.
    let b = v.to_be_bytes();
    bx(b"dac3", &[b[1], b[2], b[3]])
}

/// The `dec3` config box (ETSI TS 102 366 Annex F.6): one independent substream and its
/// dependents. data_rate(13) num_ind_sub(3) fscod(2) bsid(5) reserved(1) asvc(1) bsmod(3)
/// acmod(3) lfeon(1) reserved(3) num_dep_sub(4), then chan_loc(9) or reserved(1).
// data_rate must be non-zero: parse_eac3 computes it, and parse_frame_set for an access unit
// with dependent substreams.
pub(super) fn dec3_box(c: &DolbyConfig) -> Vec<u8> {
    let mut v: u64 = 0;
    let mut push = |val: u64, bits: u32| v = (v << bits) | (val & ((1u64 << bits) - 1));
    // Saturate rather than let `push`'s mask wrap a rate that does not fit the
    // 13-bit field: a truncated/garbage frame yielding e.g. 9000 kbit/s would
    // otherwise be declared as 808.
    push(
        c.data_rate_kbps.min(DEC3_MAX_DATA_RATE_KBPS) as u64,
        DEC3_DATA_RATE_BITS,
    );
    push(0, 3); // num_ind_sub - 1 = 0 (one substream)
    push(c.fscod as u64, 2);
    push(c.bsid as u64, 5);
    push(0, 1); // reserved
    push(0, 1); // asvc
    push(c.bsmod as u64, 3);
    push(c.acmod as u64, 3);
    push(c.lfeon as u64, 1);
    push(0, 3); // reserved
    push(c.num_dep_sub as u64, 4);
    if c.num_dep_sub == 0 {
        push(0, 1); // reserved
    } else {
        push(c.chan_loc as u64, 9);
    }
    // 40 or 48 bits → the low 5 or 6 bytes of the big-endian u64.
    let b = v.to_be_bytes();
    let from = if c.num_dep_sub == 0 { 3 } else { 2 };
    bx(b"dec3", &b[from..])
}

/// Build an audio sample entry (`ac-3` / `ec-3` / `dtsc` / `dtsh` / `mp4a`) with the
/// given config box. `AudioSampleEntry` per ISO/IEC 14496-12 §12.2.3.
pub(super) fn audio_sample_entry(
    fourcc: &[u8; 4],
    channels: u16,
    sample_rate: u32,
    config: &[u8],
) -> Vec<u8> {
    // samplerate is 16.16 fixed point; the integer rate in the high 16 bits. The
    // integer part is only 16 bits, so cap at 65535 — 96/192 kHz (DTS-HD) would
    // otherwise overflow u32 and write a garbage rate (the true rate is in ddts).
    let rate = sample_rate.min(0xFFFF) << 16;
    let entry = [
        &[0u8; 6][..],       // reserved
        &1u16.to_be_bytes(), // data_reference_index
        &[0u8; 8],           // reserved (version 0)
        &channels.to_be_bytes(),
        &16u16.to_be_bytes(), // samplesize
        &[0u8; 4],            // pre_defined, reserved
        &rate.to_be_bytes(),
        config,
    ];
    bx(fourcc, &entry.concat())
}

/// The integer sample rate `audio_sample_entry` wrote into `entry`, if it is long enough.
pub(super) fn entry_sample_rate(entry: &[u8]) -> Option<u32> {
    let rate = entry.get(32..36)?;
    Some(u32::from_be_bytes([rate[0], rate[1], rate[2], rate[3]]) >> 16)
}

// ── DTS (dtsc/dtsh + ddts) ───────────────────────────────────────────────────

/// Put the measured average rate in the `ddts` of a `dtsh` entry, whose core header names only
/// the core's. Maximum 0 = unknown (ETSI TS 102 114 V1.6.1 E.2.2.3.2).
pub(super) fn set_dtsh_rates(entry: &mut [u8], avg: u32) {
    // 36-byte sample entry, then ddts: size, type, frequency, maxBitrate, avgBitrate.
    if entry.get(4..8) != Some(&b"dtsh"[..]) || entry.get(40..44) != Some(&b"ddts"[..]) {
        return;
    }
    if let Some(rates) = entry.get_mut(48..56) {
        rates[..4].fill(0);
        rates[4..].copy_from_slice(&avg.to_be_bytes());
    }
}

/// The `ddts` config box (ETSI TS 102 114 Annex; DTS-in-ISO registration).
/// Describes the DTS core; whole access units (core + any extension) are passed
/// through as samples, so a DTS-HD-aware decoder still finds the extension.
fn ddts_box(c: &DtsConfig, max_rate: u32) -> Vec<u8> {
    // avg/max bitrate: derived from core frame size × frame rate (core RATE reads
    // "open/variable" for lossless, so unusable directly). Rate isn't integral
    // (e.g. 93.75 frames/s), so multiply before dividing, rounding to nearest.
    let bitrate = if c.frame_samples > 0 {
        let num = c.core_size as u64 * 8 * c.sample_rate as u64;
        let den = c.frame_samples as u64;
        ((num + den / 2) / den).min(u32::MAX as u64) as u32
    } else {
        0
    };

    let mut out = Vec::new();
    out.extend_from_slice(&max_rate.to_be_bytes()); // DTSSamplingFrequency
    out.extend_from_slice(&bitrate.to_be_bytes()); // maxBitrate
    out.extend_from_slice(&bitrate.to_be_bytes()); // avgBitrate
    out.push(if c.has_extension { 24 } else { 16 }); // pcmSampleDepth
    // FrameDuration counts samples at DTSSamplingFrequency, not the core rate.
    let at_max = (u64::from(c.frame_samples) * u64::from(max_rate))
        .checked_div(u64::from(c.sample_rate))
        .unwrap_or(u64::from(c.frame_samples));
    // Bit-packed tail (56 bits): FrameDuration2 StreamConstruction5 CoreLFEPresent1
    // CoreLayout6 CoreSize14 StereoDownmix1 RepresentationType3 ChannelLayout16
    // MultiAssetFlag1 LBRDurationMod1 ReservedBoxPresent1 Reserved5
    let frame_duration = match at_max {
        0..=512 => 0,
        513..=1024 => 1,
        1025..=2048 => 2,
        _ => 3,
    };
    // StreamConstruction: 1 = DTS core present. Whole-AU passthrough means an
    // HD decoder still parses the extension substreams from the stream itself.
    let stream_construction = 1u128;
    let mut v: u128 = 0;
    let mut push = |val: u128, bits: u32| v = (v << bits) | (val & ((1u128 << bits) - 1));
    push(frame_duration as u128, 2);
    push(stream_construction, 5);
    push(c.lfe as u128, 1);
    // CoreLayout; 31 = see ChannelLayout (ETSI TS 102 114 V1.6.1 Table E-3).
    let layout = match c.amode {
        0 | 2 | 4..=9 => c.amode as u128,
        _ => 31,
    };
    push(layout, 6);
    // CoreSize is 14 bits; core_size = FSIZE+1 (FSIZE itself 14 bits) maxes at
    // 16384 — one past the field, which `push`'s mask would wrap to 0. Clamp to
    // 16383 (one byte short) rather than 0 (decoder thinks the core is empty).
    push((c.core_size as u128).min((1u128 << 14) - 1), 14);
    push(0, 1); // StereoDownmix
    push(0, 3); // RepresentationType
    push(c.channel_layout as u128, 16);
    // MultiAssetFlag signals a second audio ASSET — distinct from `has_extension`
    // (a DTS-HD MA/HRA extension substream is still ONE asset). Deriving the flag
    // from has_extension sent parsers hunting a nonexistent asset; 0 is the only honest value.
    push(0, 1); // MultiAssetFlag
    push(0, 1); // LBRDurationMod
    push(0, 1); // ReservedBoxPresent
    push(0, 5); // Reserved
    // 56 bits → the low 7 bytes of the big-endian u128.
    let b = v.to_be_bytes();
    out.extend_from_slice(&b[9..16]);
    bx(b"ddts", &out)
}

// DTS sample-entry samplerate: the family base of the maximum rate (ETSI TS 102 114
// E.2.2.2); the 4x core rates join their family per Table 5-6.
fn dts_entry_rate(max_rate: u32) -> u32 {
    match max_rate {
        12_000 | 24_000 | 48_000 | 96_000 | 192_000 => 48_000,
        11_025 | 22_050 | 44_100 | 88_200 | 176_400 => 44_100,
        8_000 | 16_000 | 32_000 | 64_000 | 128_000 => 32_000,
        other => other,
    }
}

/// The MP4 AudioSampleEntry for a Dolby or DTS frame, or `None` when the codec is neither or
/// the frame does not parse. AAC and MPEG audio use [`mpeg_sample_entry`]; [`audio_fits`] says
/// which codecs are muxable. `stream_hz` is the title's rate for the track (0 if unknown).
pub(super) fn dolby_dts_sample_entry(
    codec: Codec,
    first_frame: &[u8],
    stream_hz: u32,
) -> Option<Vec<u8>> {
    match codec {
        Codec::Ac3 | Codec::Ac3Plus => {
            let c = parse_frame_set(first_frame)?;
            // Describe what was found, not the playlist's codec: a legacy bsid has no data
            // rate, so it is `ac-3` (ETSI TS 102 366 F.6.1), unless a dependent substream
            // makes the whole access unit E-AC-3.
            let ec3 = c.bsid >= EAC3_MIN_BSID || c.num_dep_sub > 0;
            // ETSI TS 102 366 F.2: a sample holds six blocks. Shorter frames are not regrouped.
            // A legacy AC-3 core (bsid below 11) has no block-count bits to read.
            let at = first_frame.windows(2).position(|w| w == [0x0B, 0x77]);
            if c.bsid >= EAC3_MIN_BSID
                && at
                    .and_then(|at| eac3_rate_blocks(&first_frame[at..]))
                    .is_some_and(|(_, blocks)| blocks < 6)
            {
                tracing::warn!(target: "mux", "MP4: E-AC-3 frames of fewer than six blocks are stored one per sample; some players may refuse the track");
            }
            let (fourcc, config): (&[u8; 4], Vec<u8>) = if ec3 {
                (b"ec-3", dec3_box(&c))
            } else {
                (b"ac-3", dac3_box(&c))
            };
            Some(audio_sample_entry(
                fourcc,
                c.channels,
                c.sample_rate,
                &config,
            ))
        }
        Codec::Dts | Codec::DtsHdMa | Codec::DtsHdHr => {
            let c = parse_dts(first_frame)?;
            // `dtsc` = DTS core; `dtsh` = DTS-HD (core + extension substreams).
            let fourcc: &[u8; 4] = if c.has_extension { b"dtsh" } else { b"dtsc" };
            let core_rate = if c.sample_rate <= 48_000 && has_x96(first_frame) {
                c.sample_rate * 2
            } else {
                c.sample_rate
            };
            // The core may run at a divisor of the stream rate (48 kHz core in 96 kHz MA).
            let max_rate = if stream_hz > core_rate && stream_hz.is_multiple_of(core_rate) {
                stream_hz
            } else {
                core_rate
            };
            Some(audio_sample_entry(
                fourcc,
                c.channels,
                dts_entry_rate(max_rate),
                &ddts_box(&c, max_rate),
            ))
        }
        _ => None,
    }
}

/// (channels, rate) of an AudioSpecificConfig the `esds` can carry: a table rate and
/// channel configuration, no escaped object type, short enough for one-byte sizes
/// (the 100-byte cap keeps every enclosing descriptor body under 128).
pub(super) fn aac_config(asc: &[u8]) -> Option<(u16, u32)> {
    const RATES: [u32; 12] = [
        96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000,
    ];
    let (b0, b1) = (*asc.first()?, *asc.get(1)?);
    if b0 >> 3 == 31 || asc.len() > 100 {
        return None;
    }
    let rate = *RATES.get(usize::from(((b0 & 7) << 1) | (b1 >> 7)))?;
    let channels = match (b1 >> 3) & 0x0F {
        c @ 1..=6 => u16::from(c),
        7 => 8,
        _ => return None,
    };
    Some((channels, rate))
}

// One MPEG-4 descriptor (14496-1 §7.2.2.1): tag, one-byte size (every body here is < 128).
fn descriptor(tag: u8, body: &[u8]) -> Vec<u8> {
    [&[tag, body.len() as u8][..], body].concat()
}

/// The `mp4a` + `esds` AudioSampleEntry (14496-14 §5.6) for AAC (from its ASC) or MPEG-1/2
/// audio (from the first frame header), or `None` if neither describes the track.
pub(super) fn mpeg_sample_entry(codec: Codec, first_frame: &[u8], asc: &[u8]) -> Option<Vec<u8>> {
    // (objectTypeIndication, channels, rate, DecoderSpecificInfo)
    let (oti, channels, rate, dsi) = match codec {
        Codec::Aac => {
            let (channels, rate) = aac_config(asc)?;
            (0x40, channels, rate, descriptor(0x05, asc))
        }
        Codec::Mp2 | Codec::Mp3 => {
            let h = first_frame.get(..4)?;
            if h[0] != 0xFF || h[1] & 0xE0 != 0xE0 || h[1] & 0x06 == 0 {
                return None;
            }
            let base = [44_100, 48_000, 32_000].get(usize::from((h[2] >> 2) & 3))?;
            // version '11' MPEG-1 (11172-3), '10' MPEG-2 half rates, '00' MPEG-2.5 quarter.
            let (oti, rate) = match (h[1] >> 3) & 3 {
                3 => (0x6B, *base),
                2 => (0x69, base / 2),
                0 => (0x69, base / 4),
                _ => return None,
            };
            (oti, if h[3] >> 6 == 3 { 1 } else { 2 }, rate, Vec::new())
        }
        _ => return None,
    };
    // streamType 5 (audio) << 2 | reserved 1; bufferSizeDB, max/avg bitrate unknown (0).
    let mut config = vec![oti, 0x15];
    config.extend_from_slice(&[0; 11]);
    config.extend_from_slice(&dsi);
    let mut es = vec![0, 0, 0];
    es.extend(descriptor(0x04, &config));
    es.extend(descriptor(0x06, &[0x02]));
    let esds = bx(b"esds", &[&[0u8; 4][..], &descriptor(0x03, &es)].concat());
    Some(audio_sample_entry(b"mp4a", channels, rate, &esds))
}

/// Fit oracle for an audio codec: does `mp4://` currently carry it?
// TrueHD and LPCM are not mapped; skipped with a loud report, not silently dropped.
pub(super) fn audio_fits(codec: Codec) -> bool {
    matches!(
        codec,
        Codec::Ac3
            | Codec::Ac3Plus
            | Codec::Dts
            | Codec::DtsHdMa
            | Codec::DtsHdHr
            | Codec::Aac
            | Codec::Mp2
            | Codec::Mp3
    )
}

#[cfg(test)]
#[path = "audio_tests.rs"]
mod tests;
