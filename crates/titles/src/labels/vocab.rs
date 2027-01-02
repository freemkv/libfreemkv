//! Shared label vocabulary — canonical mappings used by ≥1 label parser.
//!
//! Labels come from BD-J authoring tool files, NOT BD spec fields. Central,
//! regression-tested source of truth for: codec brand aliases, English /
//! multi-word language name → ISO 639-2, and English text →
//! [`LabelPurpose`] / [`LabelQualifier`].
//!
//! Only maps values we are 100% certain about; unknown input passes through raw or returns
//! `None` — never guesses. Not for BD spec STN codec IDs; those decode in `mpls.rs`.

use super::{LabelPurpose, LabelQualifier};
pub use crate::language::iso639_1_to_iso639_2;

// ── Codec aliases ────────────────────────────────────────────────────────────

/// Map a codec identifier found in label data to its display name.
///
/// These are well-known codec identifiers used across multiple BD-J
/// authoring tools. Matching is case-insensitive (on-disc tokens vary:
/// `ATMOS`, `Atmos`, `atmos`). Unknown codes pass through unchanged (in
/// their original casing) so callers can still surface vendor-specific
/// tokens we haven't catalogued.
pub fn codec(code: &str) -> &str {
    match code.to_ascii_uppercase().as_str() {
        "MLP" => "TrueHD",
        "AC3" | "AC" => "Dolby Digital",
        "DDL" => "Dolby Digital Plus",
        "WAV" => "PCM",
        "ATMOS" => "Dolby Atmos",
        // "DTS" is recognized but has no distinct display alias — return
        // the original token rather than a re-cased copy.
        _ => code,
    }
}

// ── Language: English / multi-word names → ISO 639-2 ─────────────────────────

/// Result of [`lang`] — ISO code + human-readable regional variant.
///
/// `code` is ISO 639-2 (always 3 lowercase letters).
/// `variant` is the regional dialect as a human-readable English word
/// (`"Brazilian"`, `"Castilian"`, `"Canadian"`, `"Simplified"`, ...)
/// or `""` when the input names just a bare language without
/// dialect ("Spanish" → variant=""). It is a short display token
/// suitable for the [`StreamLabel::variant`](super::StreamLabel) field,
/// to be surfaced verbatim by the UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LangInfo {
    pub code: &'static str,
    pub variant: &'static str,
}

/// Map a free-form language label fragment to an ISO 639-2 code AND
/// (where applicable) its regional variant.
///
/// Handles bare English names ("English") and multi-word vendor variants ("Brazilian
/// Portuguese"); compounds are checked before bare names, so the latter returns `variant:
/// "Brazilian"` rather than a bare "Portuguese" match. Bare matches return `variant: ""`;
/// `None` means unrecognized input (never a guess).
pub fn lang(text: &str) -> Option<LangInfo> {
    let lower = text.to_lowercase();
    // Multi-word compounds first. The first hit wins, so a needle that contains another one
    // must come before it in COMPOUND_LANGS.
    for (needle, code, variant) in COMPOUND_LANGS {
        if lower.contains(needle) {
            return Some(LangInfo { code, variant });
        }
    }
    // Bare names: word-boundary match (avoid "english" inside "englishman"
    // or any other accidental substring).
    for (needle, code) in BARE_LANGS {
        if has_word(&lower, needle) {
            return Some(LangInfo { code, variant: "" });
        }
    }
    None
}

const COMPOUND_LANGS: &[(&str, &str, &str)] = &[
    ("brazilian portuguese", "por", "Brazilian"),
    ("euro portuguese", "por", "European"),
    ("european portuguese", "por", "European"),
    ("castilian spanish", "spa", "Castilian"),
    ("latin american spanish", "spa", "Latin American"),
    ("latin spanish", "spa", "Latin American"),
    ("canadian french", "fra", "Canadian"),
    ("parisian french", "fra", "Parisian"),
    ("australian english", "eng", "Australian"),
    ("austrailian english", "eng", "Australian"), // disc-corpus typo, keep matching
    ("british english", "eng", "British"),
    ("simplified chinese", "zho", "Simplified"),
    ("traditional chinese", "zho", "Traditional"),
    ("mandarin chinese", "zho", "Mandarin"),
    ("cantonese chinese", "zho", "Cantonese"),
];

// The first name of a code is its display name.
pub(super) const BARE_LANGS: &[(&str, &str)] = &[
    ("english", "eng"),
    ("spanish", "spa"),
    ("french", "fra"),
    ("german", "deu"),
    ("italian", "ita"),
    ("japanese", "jpn"),
    ("chinese", "zho"),
    ("mandarin", "zho"),
    ("cantonese", "zho"),
    ("portuguese", "por"),
    ("polish", "pol"),
    ("czech", "ces"),
    ("hungarian", "hun"),
    ("dutch", "nld"),
    ("korean", "kor"),
    ("arabic", "ara"),
    ("hindi", "hin"),
    ("turkish", "tur"),
    ("thai", "tha"),
    ("swedish", "swe"),
    ("norwegian", "nor"),
    ("danish", "dan"),
    ("finnish", "fin"),
    ("hebrew", "heb"),
    ("russian", "rus"),
    ("greek", "ell"),
    ("vietnamese", "vie"),
    ("indonesian", "ind"),
    ("malay", "msa"),
    ("ukrainian", "ukr"),
    ("romanian", "ron"),
    ("bulgarian", "bul"),
    ("croatian", "hrv"),
    ("serbian", "srp"),
    ("slovak", "slk"),
    ("slovenian", "slv"),
    ("estonian", "est"),
    ("latvian", "lav"),
    ("lithuanian", "lit"),
    ("icelandic", "isl"),
    ("basque", "eus"),
    ("catalan", "cat"),
    ("galician", "glg"),
];

/// Map a short menu-graphic language token (as embedded in authoring
/// filenames like `Feature_UHD01_Eng_Composite1.png`) to an ISO-639-2/T code.
///
/// These filename tokens are compact 2/3-letter abbreviations, NOT the full
/// language names [`lang`] handles, so they get their own certain table.
/// Accepts the ISO-639-2/B spellings some tools emit (`ger`, `fre`, `chi`)
/// and normalizes to /T (`deu`, `fra`, `zho`). Case-insensitive. Returns
/// `None` for anything not in the table — never guesses.
pub fn menu_lang(token: &str) -> Option<&'static str> {
    let t = token.trim().to_ascii_lowercase();
    let code = match t.as_str() {
        "eng" | "en" => "eng",
        "ger" | "deu" | "de" => "deu",
        "fre" | "fra" | "fr" => "fra",
        "spa" | "es" => "spa",
        "ita" | "it" => "ita",
        "por" | "pt" => "por",
        "jpn" | "jap" | "ja" => "jpn",
        "kor" | "ko" => "kor",
        "chi" | "zho" | "zh" => "zho",
        "rus" | "ru" => "rus",
        "dut" | "nld" | "nl" => "nld",
        "pol" | "pl" => "pol",
        "cze" | "ces" | "cs" => "ces",
        "dan" | "da" => "dan",
        "fin" | "fi" => "fin",
        "nor" | "no" => "nor",
        "swe" | "sv" => "swe",
        "hun" | "hu" => "hun",
        "gre" | "ell" | "el" => "ell",
        "tur" | "tr" => "tur",
        "ara" | "ar" => "ara",
        "hin" | "hi" => "hin",
        "tha" | "th" => "tha",
        "ukr" | "uk" => "ukr",
        "cat" | "ca" => "cat",
        _ => return None,
    };
    Some(code)
}

// ── ISO 639-1 → ISO 639-2 ────────────────────────────────────────────────────

// ── Purpose ──────────────────────────────────────────────────────────────────

/// Classify a free-form English label string into a [`LabelPurpose`].
/// Case-insensitive; single words word-boundary matched, phrases substring
/// matched:
/// - "commentary", "director's commentary" → `Commentary`
/// - "descriptive", "description", "audio description", "described" → `Descriptive`
/// - "score", "music only" → `Score`
/// - "ime" (alternate music for closing themes etc.) → `Ime`
/// - anything else → `Normal`
pub fn purpose(text: &str) -> LabelPurpose {
    let lower = text.to_lowercase();
    // Multi-word compounds first — they're more specific.
    if lower.contains("audio description") || lower.contains("descriptive service") {
        return LabelPurpose::Descriptive;
    }
    if lower.contains("music only") {
        return LabelPurpose::Score;
    }
    if has_word(&lower, "commentary") {
        return LabelPurpose::Commentary;
    }
    if has_word(&lower, "descriptive")
        || has_word(&lower, "description")
        || has_word(&lower, "described")
    {
        return LabelPurpose::Descriptive;
    }
    if has_word(&lower, "score") {
        return LabelPurpose::Score;
    }
    if has_word(&lower, "ime") {
        return LabelPurpose::Ime;
    }
    LabelPurpose::Normal
}

// ── Qualifier ────────────────────────────────────────────────────────────────

/// Classify a free-form English label string into a [`LabelQualifier`].
///
/// Recognized keywords (case-insensitive, word-boundary matched):
/// - "sdh", "captions" → `Sdh`
/// - "forced", "forced narrative" → `Forced`
/// - "rnib", "descriptive service" → `DescriptiveService`
/// - anything else → `None`
///
/// SDH wins over Forced when both are present.
pub fn qualifier(text: &str) -> LabelQualifier {
    let lower = text.to_lowercase();
    if has_word(&lower, "sdh") || has_word(&lower, "captions") {
        return LabelQualifier::Sdh;
    }
    if lower.contains("descriptive service") || has_word(&lower, "rnib") {
        return LabelQualifier::DescriptiveService;
    }
    if has_word(&lower, "forced") {
        return LabelQualifier::Forced;
    }
    LabelQualifier::None
}

// ── Internal: word-boundary matching ────────────────────────────────────────

// True if `needle` appears in `haystack` at non-alphanumeric boundaries (`haystack` assumed
// lowercase).
fn has_word(haystack: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    // Char-aware, not byte-level: an accented/CJK char adjacent to the match is
    // alphanumeric and so NOT a boundary, preventing false positives like "sdh"
    // inside "cafésch". Needles are ASCII, so byte offsets align with char bounds.
    for (idx, _) in haystack.match_indices(needle) {
        // Char immediately before the match.
        let before_is_alnum = haystack[..idx]
            .chars()
            .next_back()
            .is_some_and(char::is_alphanumeric);
        // Char immediately after the match.
        let after_is_alnum = haystack[idx + needle.len()..]
            .chars()
            .next()
            .is_some_and(char::is_alphanumeric);
        if !before_is_alnum && !after_is_alnum {
            return true;
        }
    }
    false
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "vocab_tests.rs"]
mod tests;
