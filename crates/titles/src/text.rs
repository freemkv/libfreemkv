//! Text as discs write it.

/// `s` cut to at most `max` bytes, between characters.
pub fn truncate_str(s: &str, max: usize) -> &str {
    let mut end = s.len().min(max);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Disc-authored text as shown and put in file names: a line break or tab becomes a space,
/// other control characters (an escape sequence) are dropped.
pub fn display_text(s: &str) -> String {
    let mut out = String::new();
    for piece in s.split(['\n', '\r', '\t', '\x0b', '\x0c']) {
        let kept: String = piece.chars().filter(|c| !c.is_control()).collect();
        let kept = kept.trim();
        if !kept.is_empty() {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(kept);
        }
    }
    out
}

/// Disc-derived text for a line-oriented or XML file: control characters (and U+FFFE / U+FFFF)
/// outside `allow` are written in their `escape_debug()` form instead of raw.
pub fn escape_controls(s: &str, allow: &[char]) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if (c.is_control() && !allow.contains(&c)) || matches!(c, '\u{FFFE}' | '\u{FFFF}') {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}
