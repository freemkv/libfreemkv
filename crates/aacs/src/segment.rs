//! AACS 2.1 FMTS forensic segment map — `AACS/IndividualSegment.tbl`.
//!
//! An FMTS main feature interleaves short forensic **segments**, each with an
//! **index** (1..32) selecting one of 32 forensic index keys to decrypt that
//! segment's units in place of the ordinary CPS Unit Key. This table says
//! WHERE the segments live and which index each carries.
//!
//! Format (validated against a retail AACS 2.1 disc):
//! ```text
//!   header (8 bytes):  u32 type | u16 count | u16 record_size (= 16)
//!   record[count] (16 bytes each):
//!     u32 marker (= 0x01000000) | u16 index | u16 flag (= 1)
//!     u32 start_spn | u32 end_spn        (source-packet numbers, inclusive)
//! ```

/// Fixed size of one `IndividualSegment.tbl` record.
pub const SEGMENT_RECORD_LEN: usize = 16;

/// One forensic segment: the inclusive source-packet range it occupies in the
/// FMTS clip.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Segment {
    /// Forensic index tag, 1..=32 (field@4 of the record). Cycles across the
    /// table rather than counting up — it selects WHICH of the 32 index keys
    /// decrypts this range. (`0` is not used here; the default/non-forensic
    /// content carries no segment record at all.)
    pub index: u16,
    /// First source packet of the segment (inclusive).
    pub start_spn: u32,
    /// Last source packet of the segment (inclusive).
    pub end_spn: u32,
}

/// Parse `IndividualSegment.tbl` into its forensic segments, in table
/// order. Returns `None` when the header is malformed, the record size is not
/// [`SEGMENT_RECORD_LEN`], or the declared record count overruns the buffer —
/// so a truncated / foreign table degrades to "no segment map" rather than
/// yielding bogus ranges.
pub fn parse_individual_segments(tbl: &[u8]) -> Option<Vec<Segment>> {
    if tbl.len() < 8 {
        return None;
    }
    let count = u16::from_be_bytes([tbl[4], tbl[5]]) as usize;
    let record_size = u16::from_be_bytes([tbl[6], tbl[7]]) as usize;
    if record_size != SEGMENT_RECORD_LEN {
        return None;
    }
    if 8usize.checked_add(count.checked_mul(record_size)?)? > tbl.len() {
        return None;
    }
    let records = tbl[8..].as_chunks::<SEGMENT_RECORD_LEN>().0;
    let be32 = |r: &[u8; SEGMENT_RECORD_LEN], at: usize| {
        u32::from_be_bytes([r[at], r[at + 1], r[at + 2], r[at + 3]])
    };
    let segments = records[..count].iter().map(|r| Segment {
        index: u16::from_be_bytes([r[4], r[5]]),
        start_spn: be32(r, 8),
        end_spn: be32(r, 12),
    });
    Some(segments.collect())
}

#[cfg(test)]
#[path = "segment_tests.rs"]
mod tests;
