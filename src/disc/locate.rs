//! Where byte ranges of a disc fall within a title: bytes, chapter and movie time.

use super::{Chapter, DiscTitle};
use crate::consts::SECTOR_BYTES_U64;

/// Calculate how many bytes of bad/unreadable data fall within a title's extents.
/// Public so autorip can use it for main-movie lost_ms computation.
pub fn bytes_bad_in_title(title: &DiscTitle, bad_ranges: &[(u64, u64)]) -> u64 {
    if bad_ranges.is_empty() || title.extents.is_empty() {
        return 0;
    }
    // Overlap each bad range against every extent individually — a single
    // bounding box would count inter-extent gaps (other titles' data, BDMV
    // metadata) as bad bytes, over-counting lost_ms for non-contiguous titles.
    let mut total: u64 = 0;
    for ext in &title.extents {
        let es = (ext.start_lba as u64) * SECTOR_BYTES_U64;
        let ee = ((ext.start_lba as u64) + (ext.sector_count as u64)) * SECTOR_BYTES_U64;
        for (pos, size) in bad_ranges {
            let r_start = *pos;
            let r_end = pos.saturating_add(*size);
            let overlap_start = r_start.max(es);
            let overlap_end = r_end.min(ee);
            total = total.saturating_add(overlap_end.saturating_sub(overlap_start));
        }
    }
    total
}

// Byte offset of `lba` within `title`'s extents (concatenated in order), or
// `None` if outside every extent — maps a disc LBA into the title's virtual
// contiguous stream. (Moved from autorip — clients must not re-derive it.)
pub(super) fn byte_offset_in_title(lba: u32, title: &DiscTitle) -> Option<u64> {
    let mut cumulative = 0u64;
    for ext in &title.extents {
        // Saturating like other extent-end computations (ECMA-167 LBAs are
        // 32-bit); a malformed extent near u32::MAX would otherwise panic in
        // debug or wrap to a tiny end LBA in release, hiding the true offset.
        let ext_end = ext.start_lba.saturating_add(ext.sector_count);
        if lba >= ext.start_lba && lba < ext_end {
            return Some(
                cumulative.saturating_add((lba - ext.start_lba) as u64 * SECTOR_BYTES_U64),
            );
        }
        cumulative = cumulative.saturating_add(ext.sector_count as u64 * SECTOR_BYTES_U64);
    }
    None
}

/// The 1-based chapter index + movie-time offset a byte position within a title
/// falls in, or `None` if the title has no size/chapters. Pure helper for the
/// range→chapter/time annotation the progress drilldown ([`locate_ranges`])
/// renders — also used by autorip's done-card range annotation. (Formerly lived
/// in the removed standalone sector-verify module.)
pub fn chapter_at_offset(
    chapters: &[Chapter],
    byte_offset: u64,
    duration_secs: f64,
    total_bytes: u64,
) -> Option<(usize, f64)> {
    if total_bytes == 0 || chapters.is_empty() {
        return None;
    }
    let time_secs = byte_offset as f64 / total_bytes as f64 * duration_secs;
    let mut chapter_idx = 0;
    for (i, ch) in chapters.iter().enumerate() {
        if ch.time_secs <= time_secs {
            chapter_idx = i;
        } else {
            break;
        }
    }
    Some((chapter_idx + 1, time_secs))
}

/// The 1-based chapter and the movie-time offset an LBA falls in: `(None, None)` outside the
/// title, and no chapter in a title without any.
pub(super) fn range_chapter(lba: u32, title: &DiscTitle) -> (Option<u32>, Option<f64>) {
    let Some(at) = byte_offset_in_title(lba, title) else {
        return (None, None);
    };
    let (size, secs) = (title.size_bytes, title.duration_secs);
    if title.chapters.is_empty() {
        // The time needs no chapters.
        let timed = size > 0 && secs > 0.0;
        return (None, timed.then_some(at as f64 / size as f64 * secs));
    }
    chapter_at_offset(&title.chapters, at, secs, size)
        .map_or((None, None), |(ch, t)| (Some(ch as u32), Some(t)))
}

/// Annotate raw bad byte-ranges with chapter + movie time, producing the
/// rendered drilldown ([`crate::progress::LocatedProgress`]) a client draws.
/// `raw` is the mapfile's `(byte_pos, byte_len)` set for whichever statuses
/// the caller cares about (the live "Maybe" set, or terminal `Unreadable`).
/// Sorted by movie time inside the title, then by size, and capped at 50; `truncated`
/// reports the overflow. `bps` (title bytes/sec) is derived from the title so callers
/// don't thread it. Single place range→chapter/time annotation happens.
pub fn locate_ranges(raw: &[(u64, u64)], title: &DiscTitle) -> crate::progress::LocatedProgress {
    use crate::consts::MILLIS_PER_SEC;
    use crate::progress::{LocatedProgress, LocatedRange};
    const MAX_LOCATED: usize = 50;
    let bps = if title.duration_secs > 0.0 {
        title.size_bytes as f64 / title.duration_secs
    } else {
        0.0
    };
    let num_ranges = raw.len() as u32;
    let ms = |bytes: u64| {
        if bps > 0.0 {
            bytes as f64 * MILLIS_PER_SEC / bps
        } else {
            0.0
        }
    };
    // Movie time is what of a range lies in the title: menus and extras have none. A title
    // with no extents cannot say, so a range counts whole there.
    let unmapped = title.extents.is_empty();
    let mut sized: Vec<(u64, u64, u64)> = raw
        .iter()
        .map(|&(pos, size)| {
            let inside = if unmapped {
                size
            } else {
                bytes_bad_in_title(title, &[(pos, size)])
            };
            (inside, pos, size)
        })
        .collect();
    let inside = if unmapped {
        0
    } else {
        sized.iter().fold(0u64, |sum, r| sum.saturating_add(r.0))
    };
    sized.sort_by_key(|r| std::cmp::Reverse((r.0, r.2)));
    let largest_gap_ms = sized.first().map_or(0.0, |r| ms(r.0));
    let truncated = sized.len().saturating_sub(MAX_LOCATED) as u32;
    sized.truncate(MAX_LOCATED);
    let ranges: Vec<LocatedRange> = sized
        .iter()
        .map(|&(bytes, pos, size)| {
            let lba = pos / SECTOR_BYTES_U64;
            let count = (size / SECTOR_BYTES_U64) as u32;
            // A range that starts outside the title is placed where it first enters it.
            let end = pos.saturating_add(size).div_ceil(SECTOR_BYTES_U64);
            let first = u32::try_from(lba).ok();
            let at = first
                .filter(|&l| byte_offset_in_title(l, title).is_some())
                .or_else(|| {
                    title.extents.iter().find_map(|e| {
                        let from = u64::from(e.start_lba).max(lba);
                        let to = (u64::from(e.start_lba) + u64::from(e.sector_count)).min(end);
                        (from < to).then(|| u32::try_from(from).ok()).flatten()
                    })
                });
            let (chapter, time_offset_secs) = at.map_or((None, None), |l| range_chapter(l, title));
            LocatedRange {
                lba,
                count,
                duration_ms: ms(bytes),
                chapter,
                time_offset_secs,
            }
        })
        .collect();
    LocatedProgress {
        ranges,
        num_ranges,
        truncated,
        main_at_risk_ms: ms(inside),
        largest_gap_ms,
    }
}
