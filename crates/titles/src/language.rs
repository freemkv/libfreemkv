//! Language codes: ISO 639-1 and 639-2, and which of them name one language.

// A row of these tables is a code and the code it stands for.

// All of ISO 639-1, each with its ISO 639-2/T code.
const ISO_639_1_TO_2: &[&str] = &[
    "aa aar", "ab abk", "ae ave", "af afr", "ak aka", "am amh", "an arg", "ar ara", "as asm",
    "av ava", "ay aym", "az aze", "ba bak", "be bel", "bg bul", "bh bih", "bi bis", "bm bam",
    "bn ben", "bo bod", "br bre", "bs bos", "ca cat", "ce che", "ch cha", "co cos", "cr cre",
    "cs ces", "cu chu", "cv chv", "cy cym", "da dan", "de deu", "dv div", "dz dzo", "ee ewe",
    "el ell", "en eng", "eo epo", "es spa", "et est", "eu eus", "fa fas", "ff ful", "fi fin",
    "fj fij", "fo fao", "fr fra", "fy fry", "ga gle", "gd gla", "gl glg", "gn grn", "gu guj",
    "gv glv", "ha hau", "he heb", "hi hin", "ho hmo", "hr hrv", "ht hat", "hu hun", "hy hye",
    "hz her", "ia ina", "id ind", "ie ile", "ig ibo", "ii iii", "ik ipk", "io ido", "is isl",
    "it ita", "iu iku", "ja jpn", "jv jav", "ka kat", "kg kon", "ki kik", "kj kua", "kk kaz",
    "kl kal", "km khm", "kn kan", "ko kor", "kr kau", "ks kas", "ku kur", "kv kom", "kw cor",
    "ky kir", "la lat", "lb ltz", "lg lug", "li lim", "ln lin", "lo lao", "lt lit", "lu lub",
    "lv lav", "mg mlg", "mh mah", "mi mri", "mk mkd", "ml mal", "mn mon", "mr mar", "ms msa",
    "mt mlt", "my mya", "na nau", "nb nob", "nd nde", "ne nep", "ng ndo", "nl nld", "nn nno",
    "no nor", "nr nbl", "nv nav", "ny nya", "oc oci", "oj oji", "om orm", "or ori", "os oss",
    "pa pan", "pi pli", "pl pol", "ps pus", "pt por", "qu que", "rm roh", "rn run", "ro ron",
    "ru rus", "rw kin", "sa san", "sc srd", "sd snd", "se sme", "sg sag", "si sin", "sk slk",
    "sl slv", "sm smo", "sn sna", "so som", "sq sqi", "sr srp", "ss ssw", "st sot", "su sun",
    "sv swe", "sw swa", "ta tam", "te tel", "tg tgk", "th tha", "ti tir", "tk tuk", "tl tgl",
    "tn tsn", "to ton", "tr tur", "ts tso", "tt tat", "tw twi", "ty tah", "ug uig", "uk ukr",
    "ur urd", "uz uzb", "ve ven", "vi vie", "vo vol", "wa wln", "wo wol", "xh xho", "yi yid",
    "yo yor", "za zha", "zh zho", "zu zul",
];

// Withdrawn ISO 639-1 codes that DVD-Video, frozen at the 1988 edition, still carries.
const ISO_639_1_DEPRECATED: &[&str] = &["iw he", "in id", "ji yi", "jw jv", "mo ro"];

// Two codes of one language: ISO 639-2/B to /T for the twenty that differ, then withdrawn ones
// that discs carry.
const ISO639_B_TO_T: &[&str] = &[
    "alb sqi", "arm hye", "baq eus", "bur mya", "chi zho", "cze ces", "dut nld", "fre fra",
    "geo kat", "ger deu", "gre ell", "ice isl", "mac mkd", "mao mri", "may msa", "per fas",
    "rum ron", "slo slk", "tib bod", "wel cym", "mol ron", "scc srp", "scr hrv",
];

// One language of several that a general code covers, and that code: Mandarin and Cantonese of
// Chinese, Bokmal and Nynorsk of Norwegian. No synonyms: each is a language of its own.
const SPECIFIC_LANGUAGES: &[&str] = &["cmn zho", "yue zho", "nob nor", "nno nor"];

// What `code`, in any case, stands for in `table`. Allocation-free, as are its callers: some run
// per slot per title.
fn lookup(table: &[&'static str], code: &str) -> Option<&'static str> {
    table.iter().find_map(|row| {
        let (from, to) = row.split_at_checked(code.len())?;
        let to = to.strip_prefix(' ')?;
        from.eq_ignore_ascii_case(code).then_some(to)
    })
}

/// The ISO 639-2/T code of an ISO 639-1 `code`, or of a withdrawn one that DVD-Video still
/// carries (`iw`, `in`, `ji`, `jw`, `mo`). Any case, trimmed; `None` for anything else.
pub fn iso639_1_to_iso639_2(code: &str) -> Option<&'static str> {
    let code = code.trim();
    lookup(
        ISO_639_1_TO_2,
        lookup(ISO_639_1_DEPRECATED, code).unwrap_or(code),
    )
}

/// The ISO 639-1 code for an ISO 639-2/T `code`, or `None` when it has none.
pub fn iso639_2_to_iso639_1(code: &str) -> Option<&'static str> {
    let mut rows = ISO_639_1_TO_2.iter().filter_map(|row| row.split_once(' '));
    let (two, _) = rows.find(|(_, three)| three.eq_ignore_ascii_case(code.trim()))?;
    Some(two)
}

/// The /T code for a /B `code` (ASCII-case-insensitive), or `None` when the two agree.
pub fn iso639_b_to_t(code: &str) -> Option<&'static str> {
    lookup(ISO639_B_TO_T, code)
}

/// The general code of a language named by its own specific one (`yue` -> `zho`), else `None`.
pub fn general_language(code: &str) -> Option<&'static str> {
    lookup(SPECIFIC_LANGUAGES, code)
}

/// Whether `code` names one language of a general code's several, as Mandarin of Chinese.
pub fn is_specific_language(code: &str) -> bool {
    general_language(code).is_some()
}

/// The code to store for a track: `und` where the disc states no language.
pub fn language_or_und(lang: &str) -> String {
    let code = if lang.is_empty() { "und" } else { lang };
    code.to_string()
}

/// The same code, or two spellings of it.
pub fn same_code(a: &str, b: &str) -> bool {
    let (a, b) = (iso639_b_to_t(a).unwrap_or(a), iso639_b_to_t(b).unwrap_or(b));
    a.eq_ignore_ascii_case(b)
}

/// The same code, or a specific language and its general code. Two specific languages of one
/// general code never match.
pub fn same_language(a: &str, b: &str) -> bool {
    same_code(a, b)
        || general_language(a).is_some_and(|general| same_code(general, b))
        || general_language(b).is_some_and(|general| same_code(a, general))
}

#[cfg(test)]
#[path = "language_tests.rs"]
mod tests;
