use super::*;

// ISO 639-1 -> 639-2/T, checked against an independently written list so a mistyped or
// swapped row cannot pass on the table's own shape.
#[test]
fn iso639_1_values_match_the_standard() {
    let want = [
        "aa:aar", "ab:abk", "ae:ave", "af:afr", "ak:aka", "am:amh", "an:arg", "ar:ara", "as:asm",
        "av:ava", "ay:aym", "az:aze", "ba:bak", "be:bel", "bg:bul", "bh:bih", "bi:bis", "bm:bam",
        "bn:ben", "bo:bod", "br:bre", "bs:bos", "ca:cat", "ce:che", "ch:cha", "co:cos", "cr:cre",
        "cs:ces", "cu:chu", "cv:chv", "cy:cym", "da:dan", "de:deu", "dv:div", "dz:dzo", "ee:ewe",
        "el:ell", "en:eng", "eo:epo", "es:spa", "et:est", "eu:eus", "fa:fas", "ff:ful", "fi:fin",
        "fj:fij", "fo:fao", "fr:fra", "fy:fry", "ga:gle", "gd:gla", "gl:glg", "gn:grn", "gu:guj",
        "gv:glv", "ha:hau", "he:heb", "hi:hin", "ho:hmo", "hr:hrv", "ht:hat", "hu:hun", "hy:hye",
        "hz:her", "ia:ina", "id:ind", "ie:ile", "ig:ibo", "ii:iii", "ik:ipk", "io:ido", "is:isl",
        "it:ita", "iu:iku", "ja:jpn", "jv:jav", "ka:kat", "kg:kon", "ki:kik", "kj:kua", "kk:kaz",
        "kl:kal", "km:khm", "kn:kan", "ko:kor", "kr:kau", "ks:kas", "ku:kur", "kv:kom", "kw:cor",
        "ky:kir", "la:lat", "lb:ltz", "lg:lug", "li:lim", "ln:lin", "lo:lao", "lt:lit", "lu:lub",
        "lv:lav", "mg:mlg", "mh:mah", "mi:mri", "mk:mkd", "ml:mal", "mn:mon", "mr:mar", "ms:msa",
        "mt:mlt", "my:mya", "na:nau", "nb:nob", "nd:nde", "ne:nep", "ng:ndo", "nl:nld", "nn:nno",
        "no:nor", "nr:nbl", "nv:nav", "ny:nya", "oc:oci", "oj:oji", "om:orm", "or:ori", "os:oss",
        "pa:pan", "pi:pli", "pl:pol", "ps:pus", "pt:por", "qu:que", "rm:roh", "rn:run", "ro:ron",
        "ru:rus", "rw:kin", "sa:san", "sc:srd", "sd:snd", "se:sme", "sg:sag", "si:sin", "sk:slk",
        "sl:slv", "sm:smo", "sn:sna", "so:som", "sq:sqi", "sr:srp", "ss:ssw", "st:sot", "su:sun",
        "sv:swe", "sw:swa", "ta:tam", "te:tel", "tg:tgk", "th:tha", "ti:tir", "tk:tuk", "tl:tgl",
        "tn:tsn", "to:ton", "tr:tur", "ts:tso", "tt:tat", "tw:twi", "ty:tah", "ug:uig", "uk:ukr",
        "ur:urd", "uz:uzb", "ve:ven", "vi:vie", "vo:vol", "wa:wln", "wo:wol", "xh:xho", "yi:yid",
        "yo:yor", "za:zha", "zh:zho", "zu:zul",
    ];
    assert_eq!(want.len(), 184);
    for pair in want {
        let (two, three) = pair.split_once(':').unwrap();
        assert_eq!(iso639_1_to_iso639_2(two), Some(three), "{two}");
    }
}

#[test]
fn iso639_1_withdrawn_dvd_codes_resolve_to_their_replacements() {
    for (old, three) in [
        ("iw", "heb"),
        ("in", "ind"),
        ("ji", "yid"),
        ("jw", "jav"),
        ("mo", "ron"),
    ] {
        assert_eq!(iso639_1_to_iso639_2(old), Some(three), "{old}");
    }
}

#[test]
fn iso639_1_accepts_jw_and_mo_dvd_aliases() {
    assert_eq!(iso639_1_to_iso639_2("jw"), Some("jav"));
    assert_eq!(iso639_1_to_iso639_2("mo"), Some("ron"));
}

// `ISO_639_1_TO_2` structural invariants: complete 184-code set, distinct keys, well-formed
// values.
#[test]
fn iso639_1_table_is_complete_and_well_formed() {
    assert_eq!(
        ISO_639_1_TO_2.len(),
        184,
        "ISO 639-1 defines 184 two-letter codes; the table must hold all \
             of them"
    );
    let mut keys: Vec<&str> = ISO_639_1_TO_2.iter().map(|(two, _)| *two).collect();
    keys.sort_unstable();
    let unique = keys.len();
    keys.dedup();
    assert_eq!(unique, keys.len(), "no ISO 639-1 code may appear twice");
    for (two, three) in ISO_639_1_TO_2 {
        assert!(
            two.len() == 2 && two.bytes().all(|b| b.is_ascii_lowercase()),
            "{two:?} is not a two-letter lowercase ISO 639-1 code"
        );
        assert!(
            three.len() == 3 && three.bytes().all(|b| b.is_ascii_lowercase()),
            "{three:?} is not a three-letter lowercase ISO 639-2 code"
        );
    }
    // The withdrawn DVD-era spellings resolve, and are not themselves
    // rows in the main table (they are aliases, not codes).
    for (old, new) in ISO_639_1_DEPRECATED {
        assert!(
            !ISO_639_1_TO_2.iter().any(|(two, _)| two == old),
            "withdrawn code {old:?} must not be a table row"
        );
        assert_eq!(
            iso639_1_to_iso639_2(old),
            iso639_1_to_iso639_2(new),
            "withdrawn code {old:?} must resolve exactly as {new:?}"
        );
    }
}

/// Trimming, case-insensitivity, and the no-guess contract.
#[test]
fn iso639_1_normalizes_input_and_never_guesses() {
    assert_eq!(iso639_1_to_iso639_2("RO"), Some("ron"));
    assert_eq!(iso639_1_to_iso639_2("  Ro  "), Some("ron"));
    assert_eq!(iso639_1_to_iso639_2("IW"), Some("heb"));
    assert_eq!(iso639_1_to_iso639_2("zz"), None);
    assert_eq!(iso639_1_to_iso639_2(""), None);
    assert_eq!(iso639_1_to_iso639_2("e"), None);
    // A three-letter code is not ISO 639-1 input — that is menu_lang's job.
    assert_eq!(iso639_1_to_iso639_2("eng"), None);
}

#[test]
fn iso639_b_codes_map_to_their_t_codes() {
    for (b, t) in [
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
    ] {
        assert_eq!(to_iso639_t(b), t, "{b}");
        assert_eq!(to_iso639_t(&b.to_ascii_uppercase()), t, "{b}");
        assert!(same_language(b, t), "{b}");
    }
    assert_eq!(to_iso639_t("eng"), "eng");
}

// The withdrawn and more specific codes the default-audio choice maps match here too.
#[test]
fn withdrawn_and_specific_language_codes_match_their_language() {
    for (code, t) in [
        ("cmn", "zho"),
        ("yue", "zho"),
        ("mol", "ron"),
        ("nob", "nor"),
        ("nno", "nor"),
        ("scc", "srp"),
        ("scr", "hrv"),
    ] {
        assert!(same_language(code, t), "{code}");
        assert!(same_language(code, code), "{code}");
    }
    assert!(same_language("mol", "rum"));
    assert!(!same_language("scc", "scr"));
}

// The /B -> /T table holds spellings of one language only; a specific language is no spelling
// of its general code, so normalising one must leave it alone.
#[test]
fn the_synonym_table_names_no_specific_language() {
    for (from, to) in ISO639_B_TO_T {
        assert!(!is_specific_language(from) && !is_specific_language(to));
        assert_eq!(iso639_b_to_t(to), None, "{to} is the end of its chain");
    }
    for (code, general) in SPECIFIC_LANGUAGES {
        assert!(is_specific_language(code) && is_specific_language(&code.to_uppercase()));
        assert!(!is_specific_language(general));
        assert_eq!(iso639_b_to_t(code), None);
        assert!(same_language(code, general) && !same_code(code, general));
        for (other, _) in SPECIFIC_LANGUAGES {
            assert_eq!(same_language(code, other), code == other, "{code}, {other}");
        }
    }
}

// The allocation-free comparison answers as the lowercasing form it replaced, across /B and /T
// codes and case.
#[test]
fn allocation_free_language_compare_matches_the_lowercasing_form() {
    let lowered = |a: &str, b: &str| a.eq_ignore_ascii_case(b) || to_iso639_t(a) == to_iso639_t(b);
    let codes = [
        "ger", "DEU", "Ger", "fre", "fra", "eng", "ENG", "", "x", "zho", "CHI", "gér",
    ];
    for a in codes {
        for b in codes {
            assert_eq!(same_language(a, b), lowered(a, b), "{a:?} vs {b:?}");
        }
    }
}
