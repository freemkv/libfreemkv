//! Shared MPEG/Annex-B start-code scanning helpers, and the bitstream readers over them.
//!
//! H.264, HEVC, MPEG-2 and the MPEG-2 Program Stream demuxer all locate the
//! 3-byte `00 00 01` start-code prefix to delimit NAL units / PES units. A
//! single memchr-backed implementation lives here so every caller gets the
//! same SIMD-accelerated scan instead of a hand-rolled byte-by-byte loop.

use memchr::memmem::Finder;
use std::sync::LazyLock;

/// Find the position of the next start code (`00 00 01`) at or after `from`.
///
/// Backed by one prebuilt `memchr::memmem::Finder` for SIMD-accelerated bytestring search. On
/// AVX2-capable x86_64 this runs several times faster than a byte-by-byte scan;
/// on a 200 KB UHD HEVC frame the saving is in the hundreds of microseconds per
/// call. The reported offset is the start of the `00 00 01` triple, so a 4-byte
/// `00 00 00 01` start code is reported at the second `00`.
pub fn find_start_code(data: &[u8], from: usize) -> Option<usize> {
    if data.len() < from + 3 {
        return None;
    }
    static CODE: LazyLock<Finder<'static>> = LazyLock::new(|| Finder::new(b"\x00\x00\x01"));
    CODE.find(&data[from..]).map(|rel| from + rel)
}

/// Find the next start code at or after `from` whose code byte equals `want`.
pub(crate) fn find_code(data: &[u8], from: usize, want: u8) -> Option<usize> {
    let mut pos = from;
    while let Some(sc) = find_start_code(data, pos) {
        if sc + 3 >= data.len() {
            return None;
        }
        if data[sc + 3] == want {
            return Some(sc);
        }
        pos = sc + 4;
    }
    None
}

/// Skip past the start code at position `pos`, returning the first byte after
/// it. Handles both the 3-byte (`00 00 01`) and 4-byte (`00 00 00 01`) forms.
/// Returns `None` if `pos` does not begin a start code or the buffer is too
/// short to contain one.
pub fn skip_start_code(data: &[u8], pos: usize) -> Option<usize> {
    if pos + 2 >= data.len() {
        return None;
    }
    if data[pos] == 0x00 && data[pos + 1] == 0x00 {
        if pos + 3 < data.len() && data[pos + 2] == 0x00 && data[pos + 3] == 0x01 {
            return Some(pos + 4); // 4-byte start code
        }
        if data[pos + 2] == 0x01 {
            return Some(pos + 3); // 3-byte start code
        }
    }
    None
}

// MSB-first bit reader. Does NOT remove `00 00 03` escapes: callers de-escape first (HEVC SPS),
// read only leading fields no escape reaches, or read a format without escapes (DTS).
pub(crate) struct BitReader<'a> {
    data: &'a [u8],
    bit: usize,
}

impl<'a> BitReader<'a> {
    /// Reader positioned at the first bit of `data`.
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, bit: 0 }
    }

    /// Read a single bit, MSB-first. `None` once the buffer is exhausted.
    pub fn read_bit(&mut self) -> Option<u32> {
        let byte = self.bit / 8;
        if byte >= self.data.len() {
            return None;
        }
        let b = (self.data[byte] >> (7 - (self.bit & 7))) & 1;
        self.bit += 1;
        Some(b as u32)
    }

    /// Read `n` bits, MSB-first, into the low `n` bits of a `u32`. Returns
    /// `None` if fewer than `n` bits remain (the same exhaustion contract as
    /// [`read_bit`](Self::read_bit)), leaving the reader's position unspecified.
    /// `n` must be `<= 32`; a larger `n` shifts the earliest bits out of the
    /// `u32`, keeping only the last 32. `read_bits(0)` yields `Some(0)`.
    pub fn read_bits(&mut self, n: u32) -> Option<u32> {
        let from = self.bit;
        self.skip_bits(n)?;
        let bytes = &self.data[from / 8..self.bit.div_ceil(8)];
        let v = bytes.iter().fold(0u64, |v, &b| (v << 8) | u64::from(b));
        // Without the bits behind the last one read, and without those ahead of the first.
        let v = v >> (self.bit.next_multiple_of(8) - self.bit);
        Some((v & ((1 << n.min(32)) - 1)) as u32)
    }

    /// Skip `n` bits; `None` if that would run past the end.
    pub fn skip_bits(&mut self, n: u32) -> Option<()> {
        let end = self.data.len() * 8;
        self.bit = (self.bit.checked_add(n as usize)).filter(|&bit| bit <= end)?;
        Some(())
    }

    /// Read an unsigned Exp-Golomb code `ue(v)` (H.264 §9.1 / HEVC §9.2):
    /// count leading zeros, read the `1` stop bit, then that many info bits;
    /// `code_num = 2^leadingZeros - 1 + info`. `None` on truncation or an
    /// absurdly long code (>31 leading zeros — malformed input, not a real
    /// slice header).
    pub fn read_ue(&mut self) -> Option<u32> {
        let mut leading_zeros = 0u32;
        while self.read_bit()? == 0 {
            leading_zeros += 1;
            if leading_zeros > 31 {
                return None;
            }
        }
        Some((1u32 << leading_zeros) - 1 + self.read_bits(leading_zeros)?)
    }

    /// Read a signed Exp-Golomb code `se(v)` (H.264 §9.1.1 / HEVC §9.2): code_num k maps to
    /// `(−1)^(k+1)·Ceil(k÷2)`.
    pub fn read_se(&mut self) -> Option<i64> {
        let k = self.read_ue()? as i64;
        Some(if k % 2 == 1 { (k + 1) / 2 } else { -(k / 2) })
    }
}

/// RBSP bytes of an EBSP: emulation-prevention bytes dropped (an 0x03 behind two or more
/// zeros, ITU-T H.264 §7.3.1, H.265 and SMPTE 421M alike), yielded without copying.
pub(crate) struct RbspBytes<'a> {
    src: std::slice::Iter<'a, u8>,
    zeros: usize,
}

impl<'a> RbspBytes<'a> {
    pub fn new(ebsp: &'a [u8]) -> Self {
        Self {
            src: ebsp.iter(),
            zeros: 0,
        }
    }
}

impl Iterator for RbspBytes<'_> {
    type Item = u8;
    fn next(&mut self) -> Option<u8> {
        let mut b = *self.src.next()?;
        if self.zeros >= 2 && b == 0x03 {
            self.zeros = 0;
            b = *self.src.next()?;
        }
        self.zeros = if b == 0 { self.zeros + 1 } else { 0 };
        Some(b)
    }
}

/// The first `max` RBSP bytes of `ebsp`.
pub(crate) fn unescape_ebsp(ebsp: &[u8], max: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(max.min(ebsp.len()));
    out.extend(RbspBytes::new(ebsp).take(max));
    out
}

/// Iterator over NAL units in Annex B byte stream.
/// Finds start codes (00 00 01 or 00 00 00 01) and yields the data between them.
pub(crate) struct NalIterator<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> NalIterator<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        // Skip to first start code
        let pos = find_start_code(data, 0).unwrap_or(data.len());
        Self { data, pos }
    }
}

impl<'a> Iterator for NalIterator<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        // Loop (not tail-recursion): a garbled Annex B stream with many adjacent
        // start codes yields empty NALs back-to-back, and recursing once per one
        // would overflow the stack.
        loop {
            if self.pos >= self.data.len() {
                return None;
            }

            // Skip the start code at current position
            let nal_start = skip_start_code(self.data, self.pos)?;

            // Find next start code (or end of data)
            let nal_end = find_start_code(self.data, nal_start).unwrap_or(self.data.len());

            // Strip leading zeros of the following start code: lossless since
            // rbsp_trailing_bits() sets a stop-one bit, so an RBSP's final byte
            // is never 0x00 — these zeros belong to the next prefix.
            let mut end = nal_end;
            while end > nal_start && self.data[end - 1] == 0x00 {
                end -= 1;
            }

            self.pos = nal_end;

            if end > nal_start {
                return Some(&self.data[nal_start..end]);
            }
            // Empty NAL (adjacent start codes, a zero-filled bad sector): a 0-length NALU would be
            // structurally invalid, so scan on instead of recursing.
        }
    }
}

/// Skip the head of `vui_parameters()`, which H.264 (E.1.1) and H.265 (E.2.1) share: from
/// `aspect_ratio_info_present_flag` to `chroma_sample_loc_type_bottom_field`.
pub(crate) fn skip_vui_head(r: &mut BitReader) -> Option<()> {
    if r.read_bit()? == 1 && r.read_bits(8)? == 255 {
        r.skip_bits(32)?; // aspect_ratio_idc = Extended_SAR: sar_width, sar_height
    }
    if r.read_bit()? == 1 {
        r.skip_bits(1)?; // overscan_appropriate_flag
    }
    if r.read_bit()? == 1 {
        // video_format u(3), video_full_range_flag u(1), colour_description_present_flag
        r.skip_bits(4)?;
        if r.read_bit()? == 1 {
            r.skip_bits(24)?; // colour_primaries, transfer_characteristics, matrix_coefficients
        }
    }
    if r.read_bit()? == 1 {
        r.read_ue()?; // chroma_sample_loc_type_top_field
        r.read_ue()?; // chroma_sample_loc_type_bottom_field
    }
    Some(())
}

/// Read the VUI's `num_units_in_tick` and `time_scale`: the period of one picture of
/// `ticks_per_picture` clock ticks, in 90 kHz ticks (rounded). The inner `None` is a zero field.
pub(crate) fn read_vui_period(r: &mut BitReader, ticks_per_picture: i64) -> Option<Option<i64>> {
    let num_units_in_tick = r.read_bits(32)? as i64;
    let time_scale = r.read_bits(32)? as i64;
    Some(
        (num_units_in_tick > 0 && time_scale > 0).then(|| {
            (ticks_per_picture * num_units_in_tick * 90_000 + time_scale / 2) / time_scale
        }),
    )
}

/// Picture size less the `[left, right, top, bottom]` window, whose offsets count chroma samples
/// (H.264 7.4.2.1.1, H.265 7.4.3.2.1) and, in height, `fields` lines each. `None` when empty.
pub(crate) fn cropped_size(
    (width, height): (u64, u64),
    [left, right, top, bottom]: [u32; 4],
    chroma_array_type: u32,
    fields: u64,
) -> Option<(u32, u32)> {
    let (sub_w, sub_h) = match chroma_array_type {
        1 => (2, 2),
        2 => (2, 1),
        _ => (1, 1),
    };
    let side = |pic: u64, unit: u64, a: u32, b: u32| {
        pic.checked_sub(unit * (u64::from(a) + u64::from(b)))
            .filter(|&v| v != 0)
            .and_then(|v| u32::try_from(v).ok())
    };
    Some((
        side(width, sub_w, left, right)?,
        side(height, sub_h * fields, top, bottom)?,
    ))
}

#[cfg(test)]
#[path = "startcode_tests.rs"]
mod tests;
