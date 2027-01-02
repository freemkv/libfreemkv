use super::*;
use udf::Fault;
use udf::fixture::*;

// The name and the content of a title file.
type MetaFile<'a> = (&'a str, &'a [u8]);

// `name` comes before `title`, in any namespace prefix; what is empty, markup or the bare
// "Blu-ray" of some discs is passed over.
#[test]
fn a_document_states_its_title() {
    for (body, want) in [
        ("<di:name>Aurora Drift</di:name>", Some("Aurora Drift")),
        (
            "<di:name>\n  Aurora Drift\n  </di:name>",
            Some("Aurora Drift"),
        ),
        ("<name>The Film</name>", Some("The Film")),
        ("<x:name>The Film</x:name>", Some("The Film")),
        (
            "<di:name xml:lang=\"en\">The Film</di:name>",
            Some("The Film"),
        ),
        ("<di:title>Echo Chamber</di:title>", Some("Echo Chamber")),
        ("<di:name>A</di:name><di:title>B</di:title>", Some("A")),
        ("<di:name></di:name><di:title>B</di:title>", Some("B")),
        ("<di:name>   </di:name><di:title>B</di:title>", Some("B")),
        ("<di:name>   </di:name>", None),
        ("<di:name>BLU-RAY</di:name>", None),
        ("<di:name> Blu-ray </di:name>", None),
        ("<di:name>Blu-ray Extras</di:name>", Some("Blu-ray Extras")),
        // A table of contents names menu entries.
        (
            "<di:name>A</di:name><di:tableOfContents><di:titleName>B</di:titleName>\
             </di:tableOfContents>",
            Some("A"),
        ),
        (
            "<di:name>Blu-ray</di:name><di:tableOfContents><di:titleName>Play</di:titleName>\
             </di:tableOfContents>",
            None,
        ),
        (
            "<di:title><di:name/><di:numSets>1</di:numSets></di:title>",
            None,
        ),
        // Entities are decoded, and then no markup.
        (
            "<di:name>Tom &amp; Jerry &#39;s &#x41;</di:name>",
            Some("Tom & Jerry 's A"),
        ),
        ("<di:name>&lt;harmony/&gt;</di:name>", Some("<harmony/>")),
        (
            "<di:name><![CDATA[a < b & c]]></di:name>",
            Some("a < b & c"),
        ),
        ("<di:name><![CDATA[a]]>b]]></di:name>", None),
        // Control characters are dropped, written raw or as a reference.
        ("<di:name>A&#27;[2JB\x07C</di:name>", Some("A[2JBC")),
        ("<di:name>Aurora&#10;Drift</di:name>", Some("Aurora Drift")),
        (
            "<di:name><![CDATA[Movie\x1b]0;pwned\x07]]></di:name>",
            Some("Movie]0;pwned"),
        ),
        ("this is not xml &&& <<< nope", None),
        ("<di:name>", None),
    ] {
        let xml = format!("<?xml version=\"1.0\"?><disclib><di:discinfo>{body}</di:discinfo>");
        assert_eq!(title_element(&xml).as_deref(), want, "{body}");
    }
}

// A bare `<` in prose is a comparison, not a tag.
#[test]
fn text_with_markup_is_dropped() {
    for (raw, want) in [
        (
            "\n<di:thumbnail href=\"s.jpg\" />\n<di:thumbnail href=\"l.jpg\" />",
            None,
        ),
        ("Intro prose <di:thumbnail href=\"x.jpg\" /> more", None),
        ("", None),
        ("one man's quest for tea.", Some("one man's quest for tea.")),
        ("when a < b holds", Some("when a < b holds")),
    ] {
        assert_eq!(field_text(raw).as_deref(), want, "{raw}");
    }
}

#[test]
fn display_text_has_no_control_characters() {
    assert_eq!(display_text("Line\x1b[2Jone\ntwo"), "Line[2Jone two");
    assert_eq!(display_text(" \x1bA\tB "), "A B");
}

#[test]
fn what_is_no_entity_stays_as_written() {
    assert_eq!(decode_entities("&#65; &bogus; &"), "A &bogus; &");
}

#[test]
fn a_run_of_ampersands_decodes_in_linear_time() {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(decode_entities(&"&".repeat(1 << 20)));
    });
    let out = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("decoding a run of '&' did not finish");
    assert_eq!(out, "&".repeat(1 << 20));
}

// Three letters, in any case.
#[test]
fn a_title_file_is_named_by_its_language() {
    for name in ["bdmt_eng.xml", "BDMT_FRA.XML", "bdmt_jpn.xml"] {
        assert!(is_bdmt_filename(name), "{name}");
    }
    for name in [
        "bdmt_.xml",
        "bdmt_engl.xml",
        "bdmt_e1g.xml",
        "bdmt_eng.txt",
        "index.bdmv",
        "foo.xml",
    ] {
        assert!(!is_bdmt_filename(name), "{name}");
    }
}

fn disc_of(meta_folders: Vec<DirSpec>) -> (MemDisc, UdfFs) {
    let meta = dir("META", 28, vec![], meta_folders);
    let bdmv = dir("BDMV", 20, vec![], vec![meta]);
    mount(&dir("", 10, vec![], vec![bdmv]))
}

/// `/BDMV/META/DL` holding `files`, the n-th one's data at LBA `50000 + 10n`.
fn meta_disc(files: &[MetaFile]) -> (MemDisc, UdfFs) {
    let files = (0..)
        .zip(files)
        .map(|(i, (name, xml))| file_with(name, 104 + i, 50_000 + 10 * i, xml.to_vec(), false));
    disc_of(vec![dir("DL", 30, files.collect(), vec![])])
}

fn name_of(files: &[MetaFile]) -> Option<String> {
    let (mut disc, udf) = meta_disc(files);
    disc_name(&mut disc, &udf)
}

const FILM: &[u8] = b"<d><di:name>The Film</di:name></d>";
const DER_FILM: &[u8] = b"<d><di:name>Der Film</di:name></d>";
const PLACEHOLDER: &[u8] = b"<d><di:name>Blu-ray</di:name></d>";

// English first, else the first in the list with a title. Files that are no title files may name a
// chapter or a scene: there only a literal `di:name` counts.
#[test]
fn the_disc_name_comes_from_the_best_file() {
    let chapter: &[u8] = b"<d><name>Chapter 1</name></d>";
    let chapter_and_film: &[u8] = b"<d><name>Chapter 1</name><di:name>The Film</di:name></d>";
    let scene: &[u8] = b"<d><di:name>Blu-ray</di:name><di:title>Scene 1</di:title></d>";
    let cases: [(&[MetaFile], _); 8] = [
        (
            &[("bdmt_deu.xml", DER_FILM), ("bdmt_eng.xml", FILM)],
            Some("The Film"),
        ),
        (
            &[("bdmt_fra.xml", DER_FILM), ("bdmt_deu.xml", FILM)],
            Some("Der Film"),
        ),
        (
            &[("bdmt_eng.xml", PLACEHOLDER), ("bdmt_deu.xml", DER_FILM)],
            Some("Der Film"),
        ),
        (&[("bdmt_eng.txt", FILM)], None),
        (
            &[
                ("bdmt_eng.xml", PLACEHOLDER),
                ("tnmt_eng_00001.xml", chapter),
            ],
            None,
        ),
        (
            &[
                ("bdmt_eng.xml", PLACEHOLDER),
                ("tnmt_eng_00001.xml", chapter_and_film),
            ],
            Some("The Film"),
        ),
        (
            &[("bdmt_eng.xml", PLACEHOLDER), ("tnmt_eng_00001.xml", scene)],
            None,
        ),
        (&[], None),
    ];
    for (files, want) in cases {
        let names: Vec<_> = files.iter().map(|f| f.0).collect();
        assert_eq!(name_of(files).as_deref(), want, "{names:?}");
    }
}

#[test]
fn disc_name_no_meta_dir_is_none() {
    let bdmv = dir("BDMV", 20, vec![], vec![]);
    let (mut disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    assert_eq!(disc_name(&mut disc, &udf), None);
}

#[test]
fn disc_name_falls_back_past_an_unreadable_english_file() {
    // Once reading is over, no other file is tried.
    for (fault, want) in [(Fault::Sector, Some("Der Film")), (Fault::Ended, None)] {
        let (disc, udf) = meta_disc(&[("bdmt_eng.xml", FILM), ("bdmt_deu.xml", DER_FILM)]);
        let mut src = FaultyDisc::new(disc, &[PART_START + 50_000], fault, 0);
        assert_eq!(disc_name(&mut src, &udf).as_deref(), want, "{fault:?}");
    }
}

#[test]
fn a_disc_title_is_cut_to_a_bounded_length() {
    let xml = format!("<d><di:name>{}</di:name></d>", "A".repeat(10_000));
    let title = name_of(&[("bdmt_eng.xml", xml.as_bytes())]).expect("title");
    assert_eq!(title, "A".repeat(255));
}

#[test]
fn a_utf16_disc_title_is_read() {
    let units: Vec<u16> = std::str::from_utf8(FILM).unwrap().encode_utf16().collect();
    let encoded = |bytes: fn(u16) -> [u8; 2]| {
        let units = std::iter::once(0xFEFF).chain(units.iter().copied());
        units.flat_map(bytes).collect::<Vec<u8>>()
    };
    for xml in [encoded(u16::to_le_bytes), encoded(u16::to_be_bytes)] {
        let name = name_of(&[("bdmt_eng.xml", xml.as_slice())]);
        assert_eq!(name.as_deref(), Some("The Film"));
    }
}

// Four full folders, where one file states the name: it is found up to the end of the third.
#[test]
fn the_disc_title_search_is_bounded_over_all_folders() {
    for (named, want) in [((2, 31), Some("The Film")), ((3, 0), None)] {
        let folder = |i: u32| {
            let at = 200 + 40 * i;
            let file = |k: u32| {
                let (name, lba) = (format!("{k}.xml"), 50_000 + 32 * i + k);
                let xml: &[u8] = if (i, k) == named { FILM } else { b"<x/>" };
                file_with(&name, at + 2 + k, lba, xml.to_vec(), false)
            };
            let files = (0..32).map(file).collect();
            dir_at(&format!("D{i}"), at, at + 1, files, vec![])
        };
        let (disc, udf) = disc_of((0..4).map(folder).collect());
        let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
        assert_eq!(disc_name(&mut src, &udf).as_deref(), want, "{named:?}");
        let data = src.reads.iter().filter(|&&lba| lba >= PART_START + 50_000);
        let files = data.collect::<std::collections::HashSet<_>>().len();
        assert!(files <= 96, "{files} title files read");
    }
}
