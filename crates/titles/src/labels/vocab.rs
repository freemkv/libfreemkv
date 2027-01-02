//! The words of label data: codec tokens, language names, purposes and qualifiers, for every
//! label parser.
//!
//! They come from the files of authoring tools, not from a specification, so only what is
//! certain is mapped: an unknown codec passes through, an unknown language is `None`.

use super::{LabelPurpose, LabelQualifier};
use crate::language::{iso639_1_to_iso639_2, iso639_b_to_t};

/// The display name of a codec token, in any case. An unknown token is returned as written.
pub fn codec(code: &str) -> &str {
    match code.to_ascii_uppercase().as_str() {
        "MLP" => "TrueHD",
        "AC3" | "AC" => "Dolby Digital",
        "DDL" => "Dolby Digital Plus",
        "WAV" => "PCM",
        "ATMOS" => "Dolby Atmos",
        _ => code,
    }
}

/// What a language name says: its ISO 639-2/T code, and the regional variant as an English
/// word for [`StreamLabel::variant`](super::StreamLabel) (`""` for a bare language).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LangInfo {
    pub code: &'static str,
    pub variant: &'static str,
}

/// The language an English text names ("English 5.1", "Brazilian Portuguese").
pub fn lang(text: &str) -> Option<LangInfo> {
    let lower = text.to_lowercase();
    for (needle, code, variant) in COMPOUND_LANGS {
        if lower.contains(needle) {
            return Some(LangInfo { code, variant });
        }
    }
    for (needle, code) in BARE_LANGS {
        if has_word(&lower, needle) {
            return Some(LangInfo { code, variant: "" });
        }
    }
    None
}

// The first hit wins, so a needle that contains another one must come before it.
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
    ("austrailian english", "eng", "Australian"), // a typo found on discs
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

// The languages accepted as a token of a file name, where any short word can stand.
const MENU_LANGS: &[&str] = &[
    "eng", "deu", "fra", "spa", "ita", "por", "jpn", "kor", "zho", "rus", "nld", "pol", "ces",
    "dan", "fin", "nor", "swe", "hun", "ell", "tur", "ara", "hin", "tha", "ukr", "cat",
];

/// The ISO 639-2/T code of a language token in the name of a menu graphic
/// (`Feature_UHD01_Eng_Composite1.png`): an ISO 639-1 or 639-2 code, or `jap`, in any case.
pub fn menu_lang(token: &str) -> Option<&'static str> {
    let token = token.trim().to_ascii_lowercase();
    let code = match token.as_str() {
        "jap" => "jpn",
        t => iso639_1_to_iso639_2(t)
            .or_else(|| iso639_b_to_t(t))
            .unwrap_or(t),
    };
    MENU_LANGS.iter().find(|&&known| known == code).copied()
}

/// The purpose an English label text states. Single words match whole, phrases anywhere.
pub fn purpose(text: &str) -> LabelPurpose {
    let lower = text.to_lowercase();
    let word = |w| has_word(&lower, w);
    if lower.contains("audio description") || lower.contains("descriptive service") {
        LabelPurpose::Descriptive
    } else if lower.contains("music only") {
        LabelPurpose::Score
    } else if word("commentary") {
        LabelPurpose::Commentary
    } else if word("descriptive") || word("description") || word("described") {
        LabelPurpose::Descriptive
    } else if word("score") {
        LabelPurpose::Score
    } else if word("ime") {
        LabelPurpose::Ime
    } else {
        LabelPurpose::Normal
    }
}

/// The qualifier an English label text states; SDH wins over forced.
pub fn qualifier(text: &str) -> LabelQualifier {
    let lower = text.to_lowercase();
    let word = |w| has_word(&lower, w);
    if word("sdh") || word("captions") {
        LabelQualifier::Sdh
    } else if lower.contains("descriptive service") || word("rnib") {
        LabelQualifier::DescriptiveService
    } else if word("forced") {
        LabelQualifier::Forced
    } else {
        LabelQualifier::None
    }
}

/// The object audio a text names, "Dolby Atmos" or "DTS:X", else "": no codec of a stream
/// states it.
pub fn object_audio(text: &str) -> &'static str {
    let says = |needle: &str| super::contains_ci(text, needle);
    if says("atmos") {
        "Dolby Atmos"
    } else if says("dts:x") || says("dts-x") || says("dtsx") {
        "DTS:X"
    } else {
        ""
    }
}

// Whether the lower-case ASCII `needle` is a whole word of `haystack`. Any letter or digit
// beside it, an accented or CJK one too, makes it part of a longer word.
fn has_word(haystack: &str, needle: &str) -> bool {
    haystack.match_indices(needle).any(|(at, _)| {
        let (before, after) = (&haystack[..at], &haystack[at + needle.len()..]);
        !before.ends_with(char::is_alphanumeric) && !after.starts_with(char::is_alphanumeric)
    })
}

#[cfg(test)]
#[path = "vocab_tests.rs"]
mod tests;
