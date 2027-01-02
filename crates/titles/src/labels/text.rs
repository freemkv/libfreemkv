//! Label strings embedded in a binary file.

// Most strings returned, so that a hostile file of tiny runs cannot grow into memory.
const MAX_STRINGS: usize = 65_536;

/// Printable ASCII, the bytes a run is made of.
pub(super) const PRINTABLE: std::ops::RangeInclusive<u8> = 0x20..=0x7E;

/// The maximal runs of printable ASCII in `data` at least `min_len` long, at most `MAX_STRINGS`
/// of them; a cut is logged.
pub fn extract_ascii_strings(data: &[u8], min_len: usize) -> Vec<&str> {
    let mut runs = data
        .split(|b| !PRINTABLE.contains(b))
        .filter(|run| run.len() >= min_len)
        .filter_map(|run| std::str::from_utf8(run).ok());
    let out = runs.by_ref().take(MAX_STRINGS).collect();
    if runs.next().is_some() {
        tracing::debug!(
            cap = MAX_STRINGS,
            "label text: too many strings; the rest of the data is not searched"
        );
    }
    out
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
