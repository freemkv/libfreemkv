//! H.264 / HEVC parameter-set helpers: decoder configuration records (`avcC` / `hvcC`) and
//! length-prefixed NAL units as an Annex B byte stream, for the elementary-stream sinks and
//! the TS muxer.

use titles::Codec;

/// Annex B 4-byte start code.
pub(crate) const START_CODE: [u8; 4] = [0x00, 0x00, 0x00, 0x01];

// Convert a HEVCDecoderConfigurationRecord (hvcC) into Annex B NAL units. Single source of
// truth for hvcC -> Annex B across all muxers (HEVC ES, BD-TS, standard MPEG-TS) — do not
// reimplement.
pub fn hvcc_to_annex_b(hvcc: &[u8]) -> Option<Vec<u8>> {
    let (out, truncated) = hvcc_parse(hvcc);
    if truncated {
        tracing::warn!(target: "packetizer", "hvcC truncated; parameter sets may be incomplete");
    }
    out
}

// Returns the Annex B bytes and whether the record was cut short.
fn hvcc_parse(hvcc: &[u8]) -> (Option<Vec<u8>>, bool) {
    if hvcc.len() < 23 {
        return (None, false);
    }
    let num_arrays = hvcc[22] as usize;
    let mut out = Vec::new();
    let mut offset = 23;
    // Set when an inner loop exits on truncation so the outer loop stops
    // too — otherwise it would re-interpret mid-NAL bytes as the next
    // array header and synthesize spurious parameter-set NALs.
    let mut truncated = false;
    for _ in 0..num_arrays {
        if truncated {
            break;
        }
        if offset + 3 > hvcc.len() {
            truncated = true;
            break;
        }
        offset += 1; // array_completeness + nal_type byte
        let num_nalus = u16::from_be_bytes([hvcc[offset], hvcc[offset + 1]]) as usize;
        offset += 2;
        for _ in 0..num_nalus {
            if offset + 2 > hvcc.len() {
                truncated = true;
                break;
            }
            let nal_len = u16::from_be_bytes([hvcc[offset], hvcc[offset + 1]]) as usize;
            offset += 2;
            if offset + nal_len > hvcc.len() {
                truncated = true;
                break;
            }
            // ISO/IEC 14496-15 disallows zero-length NAL entries; emitting
            // a bare start code with no RBSP yields an invalid Annex B NAL.
            if nal_len == 0 {
                continue;
            }
            out.extend_from_slice(&START_CODE);
            out.extend_from_slice(&hvcc[offset..offset + nal_len]);
            offset += nal_len;
        }
    }
    (if out.is_empty() { None } else { Some(out) }, truncated)
}

// Test-only form of `append_length_prefixed_as_annex_b_sized`: allocates, and passes input that
// starts with a start code through. Production has no such probe.
#[cfg(test)]
pub(crate) fn length_prefixed_to_annex_b(data: &[u8]) -> Vec<u8> {
    // Probe for a leading Annex B start code before attempting to parse
    // length prefixes: `00 00 00 01` would otherwise parse as length 1.
    if starts_with_start_code(data) {
        return data.to_vec();
    }
    let mut out = Vec::with_capacity(data.len() + (data.len() / 32));
    append_length_prefixed_as_annex_b(&mut out, data);
    out
}

/// The NAL length-prefix width this crate's own parsers emit, and the width
/// ISO/IEC 14496-15 records declare as `lengthSizeMinusOne = 3`.
pub(crate) const DEFAULT_NAL_LENGTH_SIZE: usize = 4;

// Octets per NAL length prefix for `record`'s track, per avcC/hvcC's lengthSizeMinusOne field
// (ISO/IEC 14496-15). Falls back to DEFAULT_NAL_LENGTH_SIZE.
pub fn nal_length_size(codec: Codec, record: Option<&[u8]>) -> usize {
    let field_offset = match codec {
        Codec::H264 => 4,
        Codec::Hevc => 21,
        _ => return DEFAULT_NAL_LENGTH_SIZE,
    };
    match record.and_then(|r| r.get(field_offset)) {
        Some(&b) => (b & 0x03) as usize + 1,
        None => DEFAULT_NAL_LENGTH_SIZE,
    }
}

// Test-only: `append_length_prefixed_as_annex_b_sized` with 4-byte prefixes.
#[cfg(any(test, feature = "test-util"))]
pub fn append_length_prefixed_as_annex_b(out: &mut Vec<u8>, data: &[u8]) {
    append_length_prefixed_as_annex_b_sized(out, data, DEFAULT_NAL_LENGTH_SIZE);
}

fn clamp_length_size(n: usize) -> usize {
    if (1..=4).contains(&n) {
        n
    } else {
        DEFAULT_NAL_LENGTH_SIZE
    }
}

// The big-endian length in one prefix (ISO/IEC 14496-15: `lengthSizeMinusOne + 1` octets).
fn prefix_len(prefix: &[u8]) -> usize {
    (prefix.iter()).fold(0usize, |a, &b| (a << 8) | usize::from(b))
}

// `(offset of the length prefix, NAL)` for each whole non-empty NAL of length-prefixed `data`.
pub fn prefixed_nals(data: &[u8], n: usize) -> impl Iterator<Item = (usize, &[u8])> {
    let mut at = 0;
    std::iter::from_fn(move || {
        loop {
            let len = prefix_len(data.get(at..at + n)?);
            let nal = data.get(at + n..(at + n).checked_add(len)?)?;
            let start = at;
            at += n + len;
            if !nal.is_empty() {
                return Some((start, nal));
            }
        }
    })
}

// Bytes after the last whole NAL of length-prefixed `data`: a damaged or cut end. Zero padding
// is none.
pub fn cut_tail(data: &[u8], n: usize) -> usize {
    let n = clamp_length_size(n);
    let mut at = 0;
    while at < data.len() {
        let next = data
            .get(at..at + n)
            .and_then(|p| (at + n).checked_add(prefix_len(p)))
            .filter(|&end| end <= data.len());
        let Some(next) = next else {
            let tail = &data[at..];
            return if tail.iter().any(|&b| b != 0) {
                tail.len()
            } else {
                0
            };
        };
        at = next;
    }
    0
}

// Whether `data` holds at least one whole non-empty NAL.
pub fn has_nal(data: &[u8], n: usize) -> bool {
    prefixed_nals(data, clamp_length_size(n)).next().is_some()
}

// Whether `data` carries a parameter set of its own (H.264 SPS, PPS, subset SPS; HEVC VPS,
// SPS, PPS).
pub fn carries_param_sets(codec: Codec, data: &[u8], n: usize) -> bool {
    prefixed_nals(data, clamp_length_size(n)).any(|(_, nal)| match codec {
        Codec::H264 => matches!(nal[0] & 0x1F, 7 | 8 | 15),
        Codec::Hevc => matches!((nal[0] >> 1) & 0x3F, 32..=34),
        _ => false,
    })
}

// What a lost keyframe takes along: all up to the next keyframe, then that one's leading
// pictures, unless it is an IDR.
#[derive(Default, Clone, Copy)]
pub enum KeyLoss {
    #[default]
    None,
    Waiting,
    // Resumed on a keyframe of this time; `true` while it was the last unit.
    Resumed(i64, bool),
}

impl KeyLoss {
    // Whether the unit is written. An empty one always is, and changes nothing.
    pub fn admit(&mut self, codec: Codec, data: &[u8], n: usize, key: bool, pts: i64) -> bool {
        if data.is_empty() {
            return true;
        }
        let whole = has_nal(data, n);
        let slice = prefixed_nals(data, clamp_length_size(n))
            .map(|(_, nal)| match codec {
                Codec::H264 => nal[0] & 0x1F,
                _ => (nal[0] >> 1) & 0x3F,
            })
            .find(|t| match codec {
                Codec::H264 => (1..=5).contains(t),
                _ => *t < 32,
            });
        if key {
            // Parameter sets alone are no keyframe when its slices were cut off.
            let whole = whole && (slice.is_some() || cut_tail(data, n) == 0);
            let idr = matches!(
                (codec, slice),
                (Codec::H264, Some(5)) | (Codec::Hevc, Some(19 | 20))
            );
            *self = match *self {
                _ if !whole => Self::Waiting,
                Self::Waiting if !idr => Self::Resumed(pts, true),
                // Directly behind it: the second field of an H.264 I/I pair, the same resume point.
                Self::Resumed(k, true) if codec == Codec::H264 && !idr => {
                    Self::Resumed(k.min(pts), false)
                }
                _ => Self::None,
            };
            return whole;
        }
        if let Self::Resumed(_, first) = self {
            *first = false;
        }
        whole
            && match *self {
                Self::None => true,
                Self::Waiting => false,
                // HEVC names the pictures that need the lost ones: RASL (8, 9). A damaged time
                // says nothing.
                Self::Resumed(..) if codec == Codec::Hevc => !matches!(slice, Some(8 | 9)),
                Self::Resumed(k, _) => pts >= k,
            }
    }
}

// Annex B form of length-prefixed `data`. A NAL that is not whole is left out, with all after
// it (see `cut_tail`). `data` must not be Annex B: `00 00 00 01` reads as a 1-byte NAL.
// A `length_size` outside 1..=4 reads as DEFAULT_NAL_LENGTH_SIZE.
pub fn append_length_prefixed_as_annex_b_sized(out: &mut Vec<u8>, data: &[u8], length_size: usize) {
    for (_, nal) in prefixed_nals(data, clamp_length_size(length_size)) {
        out.extend_from_slice(&START_CODE);
        // In pieces: glibc copies a large block with `rep movsb`, and where the two places do
        // not line up that is slow on AMD Zen 3 and 4: M2TS took half as long again.
        for piece in nal.chunks(2048) {
            out.extend_from_slice(piece);
        }
    }
}

/// Whether `data` begins with a 4-byte (`00 00 00 01`) or 3-byte
/// (`00 00 01`) Annex B start code.
#[cfg(test)]
fn starts_with_start_code(data: &[u8]) -> bool {
    data.starts_with(&START_CODE) || data.starts_with(&[0x00, 0x00, 0x01])
}

// Convert an AVCDecoderConfigurationRecord (avcC) into Annex B NAL units; H.264 counterpart to
// hvcc_to_annex_b and single source of truth for avcC -> Annex B across all muxers.
pub fn avcc_to_annex_b(avcc: &[u8]) -> Option<Vec<u8>> {
    let (out, truncated) = avcc_parse(avcc);
    if truncated {
        tracing::warn!(target: "packetizer", "avcC truncated; parameter sets incomplete");
    }
    out
}

// Returns the Annex B bytes and whether the record was cut short.
fn avcc_parse(avcc: &[u8]) -> (Option<Vec<u8>>, bool) {
    // avcC fixed header is 5 bytes; byte 5 carries the SPS count (low 5 bits),
    // then the SPS array begins at byte 6 (ISO/IEC 14496-15 §5.3.3.1.2).
    const AVCC_HEADER_LEN: usize = 5;
    const NUM_SPS_MASK: u8 = 0x1F; // numOfSequenceParameterSets: low 5 bits
    if avcc.len() < AVCC_HEADER_LEN + 1 {
        return (None, false);
    }
    let num_sps = (avcc[AVCC_HEADER_LEN] & NUM_SPS_MASK) as usize;
    let mut offset = AVCC_HEADER_LEN + 1;
    let mut out = Vec::new();

    // Extract `count` length-prefixed NALs into `out`. Returns `false` if a
    // length field or NAL body runs past the end, so the caller stops rather
    // than reading further length fields out of mid-NAL bytes.
    fn take(avcc: &[u8], count: usize, offset: &mut usize, out: &mut Vec<u8>) -> bool {
        for _ in 0..count {
            if *offset + 2 > avcc.len() {
                return false;
            }
            let nal_len = u16::from_be_bytes([avcc[*offset], avcc[*offset + 1]]) as usize;
            *offset += 2;
            if *offset + nal_len > avcc.len() {
                return false;
            }
            // ISO/IEC 14496-15 disallows zero-length NAL entries; emitting a
            // bare start code with no RBSP yields an invalid Annex B NAL.
            if nal_len == 0 {
                continue;
            }
            out.extend_from_slice(&START_CODE);
            out.extend_from_slice(&avcc[*offset..*offset + nal_len]);
            *offset += nal_len;
        }
        true
    }

    let mut truncated = !take(avcc, num_sps, &mut offset, &mut out);
    if !truncated {
        // numOfPictureParameterSets is mandatory, so a missing byte is truncation too.
        if offset < avcc.len() {
            let num_pps = avcc[offset] as usize;
            offset += 1;
            truncated = !take(avcc, num_pps, &mut offset, &mut out);
        } else {
            truncated = true;
        }
    }

    (if out.is_empty() { None } else { Some(out) }, truncated)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
