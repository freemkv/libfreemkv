//! Language codes: ISO 639-1 and 639-2, and which of them name one language.

/// Complete ISO 639-1 set, paired with its ISO 639-2/T code (each code once).
pub const ISO_639_1_TO_2: &[(&str, &str)] = &[
    ("aa", "aar"),
    ("ab", "abk"),
    ("ae", "ave"),
    ("af", "afr"),
    ("ak", "aka"),
    ("am", "amh"),
    ("an", "arg"),
    ("ar", "ara"),
    ("as", "asm"),
    ("av", "ava"),
    ("ay", "aym"),
    ("az", "aze"),
    ("ba", "bak"),
    ("be", "bel"),
    ("bg", "bul"),
    ("bh", "bih"),
    ("bi", "bis"),
    ("bm", "bam"),
    ("bn", "ben"),
    ("bo", "bod"),
    ("br", "bre"),
    ("bs", "bos"),
    ("ca", "cat"),
    ("ce", "che"),
    ("ch", "cha"),
    ("co", "cos"),
    ("cr", "cre"),
    ("cs", "ces"),
    ("cu", "chu"),
    ("cv", "chv"),
    ("cy", "cym"),
    ("da", "dan"),
    ("de", "deu"),
    ("dv", "div"),
    ("dz", "dzo"),
    ("ee", "ewe"),
    ("el", "ell"),
    ("en", "eng"),
    ("eo", "epo"),
    ("es", "spa"),
    ("et", "est"),
    ("eu", "eus"),
    ("fa", "fas"),
    ("ff", "ful"),
    ("fi", "fin"),
    ("fj", "fij"),
    ("fo", "fao"),
    ("fr", "fra"),
    ("fy", "fry"),
    ("ga", "gle"),
    ("gd", "gla"),
    ("gl", "glg"),
    ("gn", "grn"),
    ("gu", "guj"),
    ("gv", "glv"),
    ("ha", "hau"),
    ("he", "heb"),
    ("hi", "hin"),
    ("ho", "hmo"),
    ("hr", "hrv"),
    ("ht", "hat"),
    ("hu", "hun"),
    ("hy", "hye"),
    ("hz", "her"),
    ("ia", "ina"),
    ("id", "ind"),
    ("ie", "ile"),
    ("ig", "ibo"),
    ("ii", "iii"),
    ("ik", "ipk"),
    ("io", "ido"),
    ("is", "isl"),
    ("it", "ita"),
    ("iu", "iku"),
    ("ja", "jpn"),
    ("jv", "jav"),
    ("ka", "kat"),
    ("kg", "kon"),
    ("ki", "kik"),
    ("kj", "kua"),
    ("kk", "kaz"),
    ("kl", "kal"),
    ("km", "khm"),
    ("kn", "kan"),
    ("ko", "kor"),
    ("kr", "kau"),
    ("ks", "kas"),
    ("ku", "kur"),
    ("kv", "kom"),
    ("kw", "cor"),
    ("ky", "kir"),
    ("la", "lat"),
    ("lb", "ltz"),
    ("lg", "lug"),
    ("li", "lim"),
    ("ln", "lin"),
    ("lo", "lao"),
    ("lt", "lit"),
    ("lu", "lub"),
    ("lv", "lav"),
    ("mg", "mlg"),
    ("mh", "mah"),
    ("mi", "mri"),
    ("mk", "mkd"),
    ("ml", "mal"),
    ("mn", "mon"),
    ("mr", "mar"),
    ("ms", "msa"),
    ("mt", "mlt"),
    ("my", "mya"),
    ("na", "nau"),
    ("nb", "nob"),
    ("nd", "nde"),
    ("ne", "nep"),
    ("ng", "ndo"),
    ("nl", "nld"),
    ("nn", "nno"),
    ("no", "nor"),
    ("nr", "nbl"),
    ("nv", "nav"),
    ("ny", "nya"),
    ("oc", "oci"),
    ("oj", "oji"),
    ("om", "orm"),
    ("or", "ori"),
    ("os", "oss"),
    ("pa", "pan"),
    ("pi", "pli"),
    ("pl", "pol"),
    ("ps", "pus"),
    ("pt", "por"),
    ("qu", "que"),
    ("rm", "roh"),
    ("rn", "run"),
    ("ro", "ron"),
    ("ru", "rus"),
    ("rw", "kin"),
    ("sa", "san"),
    ("sc", "srd"),
    ("sd", "snd"),
    ("se", "sme"),
    ("sg", "sag"),
    ("si", "sin"),
    ("sk", "slk"),
    ("sl", "slv"),
    ("sm", "smo"),
    ("sn", "sna"),
    ("so", "som"),
    ("sq", "sqi"),
    ("sr", "srp"),
    ("ss", "ssw"),
    ("st", "sot"),
    ("su", "sun"),
    ("sv", "swe"),
    ("sw", "swa"),
    ("ta", "tam"),
    ("te", "tel"),
    ("tg", "tgk"),
    ("th", "tha"),
    ("ti", "tir"),
    ("tk", "tuk"),
    ("tl", "tgl"),
    ("tn", "tsn"),
    ("to", "ton"),
    ("tr", "tur"),
    ("ts", "tso"),
    ("tt", "tat"),
    ("tw", "twi"),
    ("ty", "tah"),
    ("ug", "uig"),
    ("uk", "ukr"),
    ("ur", "urd"),
    ("uz", "uzb"),
    ("ve", "ven"),
    ("vi", "vie"),
    ("vo", "vol"),
    ("wa", "wln"),
    ("wo", "wol"),
    ("xh", "xho"),
    ("yi", "yid"),
    ("yo", "yor"),
    ("za", "zha"),
    ("zh", "zho"),
    ("zu", "zul"),
];

/// Withdrawn ISO 639-1 codes DVD-Video still carries (frozen at the 1988 edition).
pub const ISO_639_1_DEPRECATED: &[(&str, &str)] = &[
    ("iw", "he"),
    ("in", "id"),
    ("ji", "yi"),
    ("jw", "jv"),
    ("mo", "ro"),
];

/// Map an ISO 639-1 two-letter language code to its ISO 639-2/T three-letter
/// code, accepting the withdrawn DVD-era spellings (`iw`, `in`, `ji`, `jw`, `mo`) as
/// aliases for their replacements.
///
/// Covers the WHOLE of ISO 639-1, unlike the table of the languages seen in
/// the names of Blu-ray menu graphics. Case-insensitive and trimmed. Returns `None` for
/// anything that is not an ISO 639-1 code — callers decide the fallback.
pub fn iso639_1_to_iso639_2(code: &str) -> Option<&'static str> {
    let c = code.trim().to_ascii_lowercase();
    let c = ISO_639_1_DEPRECATED
        .iter()
        .find(|(old, _)| *old == c)
        .map_or(c.as_str(), |(_, new)| new);
    ISO_639_1_TO_2
        .iter()
        .find(|(two, _)| *two == c)
        .map(|(_, three)| *three)
}

/// The ISO 639-1 code for an ISO 639-2/T `code`, or `None` when it has none.
pub fn iso639_2_to_iso639_1(code: &str) -> Option<&'static str> {
    let c = code.trim().to_ascii_lowercase();
    ISO_639_1_TO_2
        .iter()
        .find(|(_, three)| *three == c)
        .map(|(two, _)| *two)
}

// Two codes of one language: ISO 639-2/B -> /T for the twenty languages that differ (MPLS keeps
// the raw /B code, vendor labels go through vocab::lang, /T), then withdrawn codes discs carry.
const ISO639_B_TO_T: [(&str, &str); 23] = [
    ("alb", "sqi"),
    ("arm", "hye"),
    ("baq", "eus"),
    ("bur", "mya"),
    ("chi", "zho"),
    ("cze", "ces"),
    ("dut", "nld"),
    ("fre", "fra"),
    ("geo", "kat"),
    ("ger", "deu"),
    ("gre", "ell"),
    ("ice", "isl"),
    ("mac", "mkd"),
    ("mao", "mri"),
    ("may", "msa"),
    ("per", "fas"),
    ("rum", "ron"),
    ("slo", "slk"),
    ("tib", "bod"),
    ("wel", "cym"),
    ("mol", "ron"),
    ("scc", "srp"),
    ("scr", "hrv"),
];

// One language of several that a general code covers, and that code: Mandarin and Cantonese of
// Chinese, Bokmal and Nynorsk of Norwegian. No synonyms: each is a language of its own.
const SPECIFIC_LANGUAGES: [(&str, &str); 4] = [
    ("cmn", "zho"),
    ("yue", "zho"),
    ("nob", "nor"),
    ("nno", "nor"),
];

fn lookup(table: &[(&str, &'static str)], code: &str) -> Option<&'static str> {
    table
        .iter()
        .find(|(from, _)| from.eq_ignore_ascii_case(code))
        .map(|&(_, to)| to)
}

/// The /T code for a /B `code` (ASCII-case-insensitive), or `None` when the two agree.
pub fn iso639_b_to_t(code: &str) -> Option<&'static str> {
    lookup(&ISO639_B_TO_T, code)
}

#[cfg(test)]
fn to_iso639_t(code: &str) -> String {
    iso639_b_to_t(code).map_or_else(|| code.to_ascii_lowercase(), str::to_string)
}

/// The general code of a language named by its own specific one (`yue` -> `zho`), else `None`.
pub fn general_language(code: &str) -> Option<&'static str> {
    lookup(&SPECIFIC_LANGUAGES, code)
}

/// Whether `code` names one language of a general code's several, as Mandarin of Chinese.
pub fn is_specific_language(code: &str) -> bool {
    general_language(code).is_some()
}

/// The code to store for a track: `und` where the disc states no language.
pub fn language_or_und(lang: &str) -> String {
    if lang.is_empty() {
        "und".to_string()
    } else {
        lang.to_string()
    }
}

/// The same code, or two spellings of it. Allocation-free, as are the ones below (they run per
/// slot per title).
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
