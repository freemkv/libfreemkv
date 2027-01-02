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
    assert_eq!(ISO_639_1_TO_2.len(), want.len());
    for pair in want {
        let (two, three) = pair.split_once(':').unwrap();
        assert_eq!(iso639_1_to_iso639_2(two), Some(three), "{two}");
        assert_eq!(iso639_2_to_iso639_1(three), Some(two), "{three}");
    }
}

#[test]
fn a_two_letter_code_is_found_by_the_t_code_alone() {
    for (code, want) in [
        (" ENG ", Some("en")),
        ("deu", Some("de")),
        ("ger", None),
        ("en", None),
        ("", None),
    ] {
        assert_eq!(iso639_2_to_iso639_1(code), want, "{code:?}");
    }
}

#[test]
fn a_track_without_a_language_is_stored_as_undetermined() {
    assert_eq!(language_or_und(""), "und");
    assert_eq!(language_or_und("fre"), "fre");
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

// Trimmed and in any case; anything that is no ISO 639-1 code is `None`, never a guess.
#[test]
fn iso639_1_normalizes_input_and_never_guesses() {
    for (code, want) in [
        ("RO", Some("ron")),
        ("  Ro  ", Some("ron")),
        ("IW", Some("heb")),
        ("zz", None),
        ("", None),
        ("e", None),
        ("eng", None),
    ] {
        assert_eq!(iso639_1_to_iso639_2(code), want, "{code:?}");
    }
}

#[test]
fn iso639_b_codes_map_to_their_t_codes() {
    for pair in [
        "alb:sqi", "arm:hye", "baq:eus", "bur:mya", "chi:zho", "cze:ces", "dut:nld", "fre:fra",
        "geo:kat", "ger:deu", "gre:ell", "ice:isl", "mac:mkd", "mao:mri", "may:msa", "per:fas",
        "rum:ron", "slo:slk", "tib:bod", "wel:cym",
    ] {
        let (b, t) = pair.split_once(':').unwrap();
        assert_eq!(iso639_b_to_t(b), Some(t), "{b}");
        assert_eq!(iso639_b_to_t(&b.to_ascii_uppercase()), Some(t), "{b}");
        assert!(same_language(b, t), "{b}");
    }
    assert_eq!(iso639_b_to_t("eng"), None);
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
    for row in ISO639_B_TO_T {
        let (from, to) = row.split_once(' ').unwrap();
        assert!(!is_specific_language(from) && !is_specific_language(to));
        assert_eq!(iso639_b_to_t(to), None, "{to} is the end of its chain");
    }
    for row in SPECIFIC_LANGUAGES {
        let (code, general) = row.split_once(' ').unwrap();
        assert!(is_specific_language(code) && is_specific_language(&code.to_uppercase()));
        assert!(!is_specific_language(general));
        assert_eq!(iso639_b_to_t(code), None);
        assert!(same_language(code, general) && !same_code(code, general));
        for other in SPECIFIC_LANGUAGES {
            let (other, _) = other.split_once(' ').unwrap();
            assert_eq!(same_language(code, other), code == other, "{code}, {other}");
        }
    }
}

// Across /B and /T codes, case and text that is no code: the codes of one number are one language.
#[test]
fn only_codes_of_one_language_are_the_same_language() {
    let codes = [
        (1, "ger"),
        (1, "DEU"),
        (1, "Ger"),
        (2, "fre"),
        (2, "fra"),
        (3, "eng"),
        (3, "ENG"),
        (4, "zho"),
        (4, "CHI"),
        (5, ""),
        (6, "x"),
        (7, "gér"),
    ];
    for (i, a) in codes {
        for (k, b) in codes {
            assert_eq!(same_language(a, b), i == k, "{a:?} vs {b:?}");
        }
    }
}
