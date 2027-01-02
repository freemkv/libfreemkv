use super::*;

#[test]
fn codec_tokens_have_display_names_in_any_case() {
    for (tokens, name) in [
        (&["MLP", "mlp", "Mlp"][..], "TrueHD"),
        (&["AC3", "ac3", "AC", "ac"], "Dolby Digital"),
        (&["DDL", "ddl"], "Dolby Digital Plus"),
        (&["WAV", "wav"], "PCM"),
        (&["ATMOS", "Atmos", "atmos"], "Dolby Atmos"),
    ] {
        for token in tokens {
            assert_eq!(codec(token), name, "{token}");
        }
    }
    for unknown in ["DTS", "dts", "FX9", "Vendor_X", ""] {
        assert_eq!(codec(unknown), unknown);
    }
}

#[test]
fn a_text_names_object_audio_in_any_spelling() {
    for (text, want) in [
        ("Dolby Atmos", "Dolby Atmos"),
        ("English TrueHD ATMOS", "Dolby Atmos"),
        ("DTS:X", "DTS:X"),
        ("DTS-X 7.1", "DTS:X"),
        ("dtsx", "DTS:X"),
        ("Dolby TrueHD", ""),
        ("DTS-HD Master Audio", ""),
        ("Dolby Digital Plus 5.1", ""),
        ("", ""),
    ] {
        assert_eq!(object_audio(text), want, "{text}");
    }
}

#[test]
fn a_bare_language_name_has_no_variant() {
    let names = "English eng Spanish spa French fra German deu Italian ita Japanese jpn Chinese zho
        Mandarin zho Cantonese zho Portuguese por Polish pol Czech ces Hungarian hun Dutch nld
        Korean kor Arabic ara Hindi hin Turkish tur Thai tha Swedish swe Norwegian nor Danish dan
        Finnish fin Hebrew heb Russian rus Greek ell Vietnamese vie Indonesian ind Malay msa
        Ukrainian ukr Romanian ron Bulgarian bul Croatian hrv Serbian srp Slovak slk Slovenian slv
        Estonian est Latvian lav Lithuanian lit Icelandic isl Basque eus Catalan cat Galician glg";
    let names: Vec<&str> = names.split_whitespace().collect();
    assert_eq!(names.len(), 2 * BARE_LANGS.len());
    for pair in names.chunks(2) {
        let (name, code) = (pair[0], pair[1]);
        for text in [
            name,
            &name.to_lowercase(),
            &format!("{name} 5.1 Dolby Digital"),
        ] {
            assert_eq!(lang(text), Some(LangInfo { code, variant: "" }), "{text}");
        }
    }
}

// Also the proof that a regional name wins over the bare one in it.
#[test]
fn a_regional_language_name_has_its_variant() {
    for (text, code, variant) in [
        ("Brazilian Portuguese 5.1", "por", "Brazilian"),
        ("Euro Portuguese", "por", "European"),
        ("European Portuguese", "por", "European"),
        ("Castilian Spanish", "spa", "Castilian"),
        ("Latin American Spanish", "spa", "Latin American"),
        ("Latin Spanish", "spa", "Latin American"),
        ("Canadian French Dolby Digital", "fra", "Canadian"),
        ("Parisian French", "fra", "Parisian"),
        ("Australian English", "eng", "Australian"),
        ("Austrailian English", "eng", "Australian"),
        ("British English", "eng", "British"),
        ("Simplified Chinese", "zho", "Simplified"),
        ("Traditional Chinese", "zho", "Traditional"),
        ("Mandarin Chinese", "zho", "Mandarin"),
        ("Cantonese Chinese", "zho", "Cantonese"),
    ] {
        assert_eq!(lang(text), Some(LangInfo { code, variant }), "{text}");
    }
}

// The first needle found wins, so none may be a part of a later one.
#[test]
fn no_compound_language_hides_a_longer_one() {
    for (i, (needle, ..)) in COMPOUND_LANGS.iter().enumerate() {
        for (longer, ..) in &COMPOUND_LANGS[i + 1..] {
            assert!(!longer.contains(needle), "{needle:?} hides {longer:?}");
        }
    }
}

#[test]
fn a_text_that_names_no_language_gives_none() {
    for text in [
        "Klingon Dolby Atmos",
        "",
        "Audio Engineering Demo",
        "englishman",
        "thaiwan",
        // Codes are not names.
        "eng",
        "fra",
        "jpn",
        "zho",
    ] {
        assert_eq!(lang(text), None, "{text}");
    }
}

#[test]
fn purpose_by_the_words_of_a_text() {
    use LabelPurpose::*;
    for (text, want) in [
        ("English Commentary", Commentary),
        ("Director's Commentary", Commentary),
        ("English Descriptive Audio", Descriptive),
        ("English Description", Descriptive),
        ("Audio Description", Descriptive),
        ("Described Video", Descriptive),
        ("English Descriptive Service", Descriptive),
        // A phrase counts inside a longer word too.
        ("nondescriptive service track", Descriptive),
        ("Music Only", Score),
        ("Isolated Score", Score),
        ("IME", Ime),
        ("English ime", Ime),
        // The word stands alone only the second time.
        ("Showtime IME", Ime),
        ("Showtime audio", Normal),
        ("Commenter Pro audio track", Normal),
        ("uncommentary", Normal),
        ("scorecard", Normal),
        ("Descriptions", Normal),
        ("English Dolby Atmos", Normal),
        ("", Normal),
    ] {
        assert_eq!(purpose(text), want, "{text}");
    }
}

#[test]
fn qualifier_by_the_words_of_a_text() {
    use LabelQualifier::*;
    for (text, want) in [
        ("English SDH", Sdh),
        ("English Captions", Sdh),
        ("English Forced SDH", Sdh),
        ("English Forced", Forced),
        ("Forced Narrative", Forced),
        ("English RNIB", DescriptiveService),
        ("English Descriptive Service", DescriptiveService),
        ("xsdhx", None),
        ("lambdash", None),
        ("uncaptions", None),
        ("Swedish", None),
        ("English", None),
        ("", None),
    ] {
        assert_eq!(qualifier(text), want, "{text}");
    }
}

#[test]
fn a_word_ends_at_anything_but_a_letter_or_digit() {
    for (text, word, want) in [
        ("english forced", "english", true),
        ("english forced", "forced", true),
        ("english", "english", true),
        ("english (sdh)", "sdh", true),
        ("commentary,extra,info", "commentary", true),
        ("café sdh", "sdh", true),
        ("日本 sdh", "sdh", true),
        ("engineering", "english", false),
        ("englishman", "english", false),
        ("aenglish", "english", false),
        ("cafésdh", "sdh", false),
        ("日本sdh", "sdh", false),
    ] {
        assert_eq!(has_word(text, word), want, "{word:?} in {text:?}");
    }
}

#[test]
fn a_menu_token_gives_the_terminology_code() {
    for (tokens, code) in [
        (&["eng", "en", "ENG", "  Eng  "][..], "eng"),
        (&["ger", "deu", "de"], "deu"),
        (&["fre", "fra", "fr"], "fra"),
        (&["spa", "es"], "spa"),
        (&["ita", "it"], "ita"),
        (&["por", "pt"], "por"),
        (&["jpn", "jap", "ja"], "jpn"),
        (&["kor", "ko"], "kor"),
        (&["chi", "zho", "zh"], "zho"),
        (&["rus", "ru"], "rus"),
        (&["dut", "nld", "nl"], "nld"),
        (&["pol", "pl"], "pol"),
        (&["cze", "ces", "cs"], "ces"),
        (&["dan", "da"], "dan"),
        (&["fin", "fi"], "fin"),
        (&["nor", "no"], "nor"),
        (&["swe", "sv"], "swe"),
        (&["hun", "hu"], "hun"),
        (&["gre", "ell", "el"], "ell"),
        (&["tur", "tr"], "tur"),
        (&["ara", "ar"], "ara"),
        (&["hin", "hi"], "hin"),
        (&["tha", "th"], "tha"),
        (&["ukr", "uk"], "ukr"),
        (&["cat", "ca"], "cat"),
    ] {
        for token in tokens {
            assert_eq!(menu_lang(token), Some(code), "{token}");
        }
    }
    // The last three are codes of languages that are not accepted here.
    for token in ["xyz", "", "is", "ro", "per"] {
        assert_eq!(menu_lang(token), None, "{token}");
    }
}
