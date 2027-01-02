//! The forensic segments of an AACS 2.1 disc, and where on the disc they lie.

pub use ::aacs::segment::{SEGMENT_RECORD_LEN, Segment, parse_individual_segments};

/// Map a clip-relative byte offset to the absolute LBA that holds it, by walking
/// the title's extents (the `.fmts` clip's sectors in file order). Segment
/// offsets in [`Segment`] are clip-relative source-packet numbers, so this is how
/// a segment's `spn` range becomes disc LBAs. `None` if the offset is past the
/// clip.
pub fn clip_byte_to_lba(extents: &[crate::disc::Extent], clip_byte: u64) -> Option<u32> {
    let mut cum = 0u64;
    for e in extents {
        let len = e.sector_count as u64 * crate::consts::SECTOR_BYTES as u64;
        if clip_byte < cum + len {
            let sector_in_ext = ((clip_byte - cum) / crate::consts::SECTOR_BYTES as u64) as u32;
            return Some(e.start_lba.saturating_add(sector_in_ext));
        }
        cum += len;
    }
    None
}

#[cfg(test)]
#[path = "segment_tests.rs"]
mod tests;
