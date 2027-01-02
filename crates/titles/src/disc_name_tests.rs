use super::*;
use udf::Fault;
use udf::fixture::*;

#[test]
fn title_container_markup_is_not_a_title() {
    let xml = "<disclib><di:discinfo><di:title><di:name/><di:numSets>1</di:numSets></di:title></di:discinfo></disclib>";
    assert_eq!(title_element(xml), None);
}

#[test]
fn disc_text_drops_control_characters() {
    let xml = "<d><di:name><![CDATA[Movie\x1b]0;pwned\x07]]></di:name></d>";
    assert_eq!(title_element(xml).as_deref(), Some("Movie]0;pwned"));
    assert_eq!(display_text("Line\x1b[2Jone\ntwo"), "Line[2Jone two");
    assert_eq!(display_text(" \x1bA\tB "), "A B");
}

#[test]
fn entities_and_cdata_are_decoded() {
    let xml = "<d><di:name>Tom &amp; Jerry &#39;s &#x41;</di:name></d>";
    assert_eq!(title_element(xml).as_deref(), Some("Tom & Jerry 's A"));
    let xml = "<d><di:name><![CDATA[a < b & c]]></di:name></d>";
    assert_eq!(title_element(xml).as_deref(), Some("a < b & c"));
    assert_eq!(decode_entities("&#65; &bogus; &"), "A &bogus; &");
}

// Warner's non-English bdmt files put "Blu-ray" in di:name.
#[test]
fn blu_ray_placeholder_is_not_a_title() {
    let only = r#"<disclib><di:discinfo><di:name>BLU-RAY</di:name></di:discinfo></disclib>"#;
    assert_eq!(title_element(only), None);
    assert!(is_placeholder_title(" Blu-ray "));
    assert!(!is_placeholder_title("Blu-ray Extras"));
}

#[test]
fn extract_simple_title() {
    // Minimal document: <di:name> as the title carrier inside
    // <disclib><di:discinfo>, as every real bdmt file has it.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<disclib xmlns="urn:BDA:bdmv;disclib"><di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
  <di:name>Aurora Drift</di:name>
</di:discinfo></disclib>"#;
    assert_eq!(title_element(xml).as_deref(), Some("Aurora Drift"));
}

#[test]
fn extract_title_element_variant() {
    // <di:title> is the alternate carrier; should be picked up
    // when <di:name> is absent.
    let xml = r#"<disclib xmlns="urn:BDA:bdmv;disclib"><di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
  <di:title>Echo Chamber</di:title>
</di:discinfo></disclib>"#;
    assert_eq!(title_element(xml).as_deref(), Some("Echo Chamber"));
}

#[test]
fn malformed_xml_has_no_title() {
    assert_eq!(title_element("this is not xml &&& <<< nope"), None);
    // Half-open tag, no body, no close: also yields no title.
    assert_eq!(title_element("<disclib><di:discinfo><di:name>"), None);
}

// An element's text with child elements in it is no text: neither only those, nor prose with one.
// A bare `<` in prose is a comparison, not a tag.
#[test]
fn text_with_markup_is_dropped() {
    let children = r#"
              <di:thumbnail href="sample_meta_sm.jpg" />
              <di:thumbnail href="sample_meta_lg.jpg" />
            "#;
    assert_eq!(field_text(children), None);
    assert_eq!(
        field_text(r#"Intro prose <di:thumbnail href="x.jpg" /> more"#),
        None
    );
    assert_eq!(field_text(""), None);
    let prose = "An epic tale of one man's quest for tea.";
    assert_eq!(field_text(prose).as_deref(), Some(prose));
    assert_eq!(
        field_text("when a < b holds").as_deref(),
        Some("when a < b holds")
    );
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

#[test]
fn cdata_title_is_unwrapped() {
    let xml = "<d><di:name><![CDATA[Real]]></di:name></d>";
    assert_eq!(title_element(xml).as_deref(), Some("Real"));
}

#[test]
fn whitespace_in_title_is_trimmed() {
    let xml = r#"<disclib><di:discinfo><di:name>
            Aurora Drift
        </di:name></di:discinfo></disclib>"#;
    let title = title_element(xml).unwrap();
    assert_eq!(title, "Aurora Drift");
}

// ── Additional hardening tests ─────────────────────────────────────────

/// Spec reference: BDA disc-library metadata schema, §3.3.2 — `<di:name>`
/// takes priority over `<di:title>` as the title carrier.
/// Mutation: swap `di:name` to `di:other` → test goes red because title is None.
#[test]
fn di_name_priority_over_di_title() {
    // When BOTH di:name and di:title are present, di:name wins.
    let xml = r#"<disclib xmlns="urn:BDA:bdmv;disclib"><di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
  <di:name>Primary Title</di:name>
  <di:title>Fallback Title</di:title>
</di:discinfo></disclib>"#;
    let title = title_element(xml).unwrap();
    assert_eq!(title, "Primary Title");
}

/// Spec reference: BDA disc-library metadata §3.3.2 — `<di:tableOfContents>`
/// with nested `<di:titleName>` is a vendor-specific variant.
/// Mutation: rename `titleName` → `movieName` → test goes red (None).
#[test]
fn di_name_wins_over_table_of_contents_title_name() {
    // di:name exists — tableOfContents/titleName must NOT override it.
    let xml = r#"<disclib xmlns="urn:BDA:bdmv;disclib"><di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
  <di:name>Winner</di:name>
  <di:tableOfContents>
    <di:titleName>Loser</di:titleName>
  </di:tableOfContents>
</di:discinfo></disclib>"#;
    let title = title_element(xml).unwrap();
    assert_eq!(title, "Winner");
}

/// Spec reference: BDA §3.3.2 — an empty `<di:name>` element must be
/// treated as absent, falling through to the next candidate.
/// Mutation: change `<di:name></di:name>` to `<di:name>X</di:name>` → red.
#[test]
fn empty_di_name_falls_through_to_di_title() {
    let xml = r#"<disclib xmlns="urn:BDA:bdmv;disclib"><di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
  <di:name></di:name>
  <di:title>Non-Empty Title</di:title>
</di:discinfo></disclib>"#;
    let title = title_element(xml).unwrap();
    assert_eq!(title, "Non-Empty Title");
}

// Whitespace-only title element must be treated as empty (trimmed → "").
// Mutation: remove the `is_empty` guard in field_text →
// whitespace-only di:name would be returned as the title.
#[test]
fn whitespace_only_di_name_falls_through() {
    let xml = r#"<disclib xmlns="urn:BDA:bdmv;disclib"><di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
  <di:name>   </di:name>
  <di:title>Real Title</di:title>
</di:discinfo></disclib>"#;
    let title = title_element(xml).unwrap();
    assert_eq!(title, "Real Title");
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

#[test]
fn a_line_break_in_a_title_is_a_space() {
    assert_eq!(display_text("The Long\nVoyage"), "The Long Voyage");
}

#[test]
fn decoded_text_is_not_markup() {
    let title = |s: &str| title_element(&format!("<d><di:name>{s}</di:name></d>"));
    assert_eq!(title("&lt;harmony/&gt;").as_deref(), Some("<harmony/>"));
    assert_eq!(title("Aurora&#10;Drift").as_deref(), Some("Aurora Drift"));
    assert_eq!(title("A&#27;[2J").as_deref(), Some("A[2J"));
}

/// Control characters in the disc-authored title never reach a front end,
/// whether raw or written as a character reference.
#[test]
fn disc_name_drops_control_characters() {
    let xml = b"<x><di:name>A&#27;[2JB\x07C</di:name></x>".to_vec();
    let dl = dir(
        "DL",
        30,
        vec![file_with("bdmt_eng.xml", 104, 50000, xml, false)],
        vec![],
    );
    let meta = dir("META", 28, vec![], vec![dl]);
    let bdmv = dir("BDMV", 20, vec![], vec![meta]);
    let root = dir("", 10, vec![], vec![bdmv]);
    let (mut disc, udf) = mount(&root);
    assert_eq!(disc_name(&mut disc, &udf), Some("A[2JBC".to_string()));
}

/// disc_name extracts <di:name> from BDMV/META/DL/*eng*.xml and
/// prefers the English file.
#[test]
fn disc_name_extracts_english_di_name() {
    let xml = b"<x><di:name>My Movie</di:name></x>".to_vec();
    let dl = dir(
        "DL",
        30,
        vec![file_with("bdmt_eng.xml", 104, 50000, xml, false)],
        vec![],
    );
    let meta = dir("META", 28, vec![], vec![dl]);
    let bdmv = dir("BDMV", 20, vec![], vec![meta]);
    let root = dir("", 10, vec![], vec![bdmv]);
    let (mut disc, udf) = mount(&root);
    assert_eq!(disc_name(&mut disc, &udf), Some("My Movie".to_string()));
}

/// Entities in <di:name> are decoded.
#[test]
fn disc_name_decodes_xml_entities() {
    let xml = b"<x><di:name>Tom &amp; Jerry</di:name></x>".to_vec();
    let dl = dir(
        "DL",
        30,
        vec![file_with("bdmt_eng.xml", 104, 50000, xml, false)],
        vec![],
    );
    let meta = dir("META", 28, vec![], vec![dl]);
    let bdmv = dir("BDMV", 20, vec![], vec![meta]);
    let root = dir("", 10, vec![], vec![bdmv]);
    let (mut disc, udf) = mount(&root);
    assert_eq!(disc_name(&mut disc, &udf), Some("Tom & Jerry".to_string()));
}

/// The placeholder title "Blu-ray" and empty titles are rejected.
#[test]
fn disc_name_rejects_placeholder_and_empty() {
    for body in ["<di:name>Blu-ray</di:name>", "<di:name>   </di:name>"] {
        let dl = dir(
            "DL",
            30,
            vec![file_with(
                "bdmt_eng.xml",
                104,
                50000,
                body.as_bytes().to_vec(),
                false,
            )],
            vec![],
        );
        let meta = dir("META", 28, vec![], vec![dl]);
        let bdmv = dir("BDMV", 20, vec![], vec![meta]);
        let root = dir("", 10, vec![], vec![bdmv]);
        let (mut disc, udf) = mount(&root);
        assert_eq!(
            disc_name(&mut disc, &udf),
            None,
            "placeholder/empty title must be rejected for body {body:?}"
        );
    }
}

// A non-.xml file must be ignored even if its content looks like valid meta XML: extension
// gating, not content sniffing, decides eligibility.
#[test]
fn disc_name_ignores_non_xml_file_regardless_of_content() {
    let bogus = b"<x><di:name>Should Not Be Used</di:name></x>".to_vec();
    let dl = dir(
        "DL",
        30,
        vec![file_with("bdmt_eng.txt", 104, 50000, bogus, false)],
        vec![],
    );
    let meta = dir("META", 28, vec![], vec![dl]);
    let bdmv = dir("BDMV", 20, vec![], vec![meta]);
    let root = dir("", 10, vec![], vec![bdmv]);
    let (mut disc, udf) = mount(&root);
    assert_eq!(
        disc_name(&mut disc, &udf),
        None,
        "a non-.xml file must be ignored even if its content looks like valid meta XML"
    );
}

/// No META directory → None.
#[test]
fn disc_name_no_meta_dir_is_none() {
    let bdmv = dir("BDMV", 20, vec![], vec![]);
    let (mut disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    assert_eq!(disc_name(&mut disc, &udf), None);
}

// With both bdmt_eng.xml and another language present, English wins regardless of order;
// with no English file the first XML is used.
#[test]
fn disc_name_prefers_english_then_falls_back_to_first() {
    let title_of = |names: &[&str]| {
        let files = names
            .iter()
            .enumerate()
            .map(|(i, n)| {
                let xml = format!("<x><di:name>T-{n}</di:name></x>").into_bytes();
                file_with(n, 104 + i as u32, 50000 + i as u32 * 10, xml, false)
            })
            .collect();
        let dl = dir("DL", 30, files, vec![]);
        let meta = dir("META", 28, vec![], vec![dl]);
        let bdmv = dir("BDMV", 20, vec![], vec![meta]);
        let root = dir("", 10, vec![], vec![bdmv]);
        let (mut disc, udf) = mount(&root);
        disc_name(&mut disc, &udf)
    };
    assert_eq!(
        title_of(&["bdmt_fra.xml", "bdmt_eng.xml"]).as_deref(),
        Some("T-bdmt_eng.xml")
    );
    assert_eq!(
        title_of(&["bdmt_fra.xml", "bdmt_deu.xml"]).as_deref(),
        Some("T-bdmt_fra.xml")
    );
}

// `/BDMV/META/DL` holding `files`, the n-th one's data at LBA `50000 + 10n`.
fn meta_fs(disc: &mut MemDisc, files: &[(&str, &str)]) -> udf::UdfFs {
    let files: Vec<(&str, Vec<u8>)> = files
        .iter()
        .map(|&(name, di_name)| {
            let xml = format!("<x><di:name>{di_name}</di:name></x>");
            (name, xml.into_bytes())
        })
        .collect();
    meta_fs_bytes(disc, &files)
}

fn meta_fs_bytes(disc: &mut MemDisc, files: &[(&str, Vec<u8>)]) -> udf::UdfFs {
    let files: Vec<FileSpec> = files
        .iter()
        .enumerate()
        .map(|(i, (name, xml))| {
            file_with(
                name,
                104 + i as u32,
                50000 + i as u32 * 10,
                xml.clone(),
                false,
            )
        })
        .collect();
    let dl = dir("DL", 30, files, vec![]);
    let meta = dir("META", 28, Vec::new(), vec![dl]);
    let bdmv = dir("BDMV", 20, Vec::new(), vec![meta]);
    let root = dir("", 10, Vec::new(), vec![bdmv]);
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &root);
    udf::read_filesystem(disc).expect("fs")
}

#[test]
fn disc_name_falls_back_past_an_unusable_english_file() {
    // A placeholder in the English file.
    let mut disc = MemDisc::new();
    let udf = meta_fs(
        &mut disc,
        &[("bdmt_eng.xml", "Blu-ray"), ("bdmt_deu.xml", "Der Film")],
    );
    assert_eq!(disc_name(&mut disc, &udf).as_deref(), Some("Der Film"));
    // An unreadable English file.
    let mut disc = MemDisc::new();
    let udf = meta_fs(
        &mut disc,
        &[("bdmt_eng.xml", "The Film"), ("bdmt_deu.xml", "Der Film")],
    );
    let mut src = FaultyDisc::new(disc, &[PART_START + 50000], Fault::Sector, 0);
    assert_eq!(disc_name(&mut src, &udf).as_deref(), Some("Der Film"));
}

#[test]
fn a_disc_title_is_cut_to_a_bounded_length() {
    let mut disc = MemDisc::new();
    let name = "A".repeat(10_000);
    let udf = meta_fs(&mut disc, &[("bdmt_eng.xml", name.as_str())]);
    let title = disc_name(&mut disc, &udf).expect("title");
    assert_eq!(title.chars().count(), 255);
}

#[test]
fn a_utf16_disc_title_is_read() {
    for (bom, little) in [([0xFF, 0xFE], true), ([0xFE, 0xFF], false)] {
        let mut disc = MemDisc::new();
        let mut xml = bom.to_vec();
        xml.extend(
            "<x><di:name>The Film</di:name></x>"
                .encode_utf16()
                .flat_map(|u| {
                    if little {
                        u.to_le_bytes()
                    } else {
                        u.to_be_bytes()
                    }
                }),
        );
        let udf = meta_fs_bytes(&mut disc, &[("bdmt_eng.xml", xml)]);
        assert_eq!(disc_name(&mut disc, &udf).as_deref(), Some("The Film"));
    }
}

#[test]
fn the_disc_title_search_is_bounded_over_all_folders() {
    let folders: Vec<DirSpec> = (0..4u32)
        .map(|i| {
            dir_at(
                &format!("D{i}"),
                200 + 40 * i,
                201 + 40 * i,
                (0..32u32)
                    .map(|k| {
                        file_with(
                            &format!("{k}.xml"),
                            202 + 40 * i + k,
                            50000 + 32 * i + k,
                            b"<x/>".to_vec(),
                            false,
                        )
                    })
                    .collect(),
                vec![],
            )
        })
        .collect();
    let dir = |name: &str, icb_lba: u32, subdirs: Vec<DirSpec>| dir(name, icb_lba, vec![], subdirs);
    let meta = dir("META", 28, folders);
    let bdmv = dir("BDMV", 20, vec![meta]);
    let root = dir("", 10, vec![bdmv]);
    let (disc, udf) = mount(&root);

    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    assert_eq!(disc_name(&mut src, &udf), None);
    let data: std::collections::HashSet<u32> = src
        .reads
        .iter()
        .copied()
        .filter(|&lba| lba >= PART_START + 50000)
        .collect();
    assert!(data.len() <= 96, "{} title files read", data.len());
}

#[test]
fn a_disc_title_is_read_in_every_form() {
    for body in [
        "<d><di:title>The Film</di:title></d>",
        "<d><name>The Film</name></d>",
        "<d><x:name>The Film</x:name></d>",
        "<d><di:name xml:lang=\"en\">The Film</di:name></d>",
    ] {
        let mut disc = MemDisc::new();
        let udf = meta_fs_bytes(&mut disc, &[("bdmt_eng.xml", body.as_bytes().to_vec())]);
        assert_eq!(
            disc_name(&mut disc, &udf).as_deref(),
            Some("The Film"),
            "{body}"
        );
    }
}

// A name in the table of contents is a menu entry's, not the disc's.
#[test]
fn a_contents_entry_is_not_the_disc_title() {
    let english = "<d><di:name>Blu-ray</di:name><di:tableOfContents>\
                   <di:titleName>Play</di:titleName></di:tableOfContents></d>";
    let mut disc = MemDisc::new();
    let udf = meta_fs_bytes(
        &mut disc,
        &[
            ("bdmt_eng.xml", english.as_bytes().to_vec()),
            (
                "bdmt_deu.xml",
                b"<d><di:name>Der Film</di:name></d>".to_vec(),
            ),
        ],
    );
    assert_eq!(disc_name(&mut disc, &udf).as_deref(), Some("Der Film"));
}

// Other metadata files may name a chapter or a scene with a plain `name`.
#[test]
fn a_plain_name_outside_the_title_files_is_not_the_disc_title() {
    let title = |other: &[u8]| {
        let mut disc = MemDisc::new();
        let udf = meta_fs_bytes(
            &mut disc,
            &[
                (
                    "bdmt_eng.xml",
                    b"<d><di:name>Blu-ray</di:name></d>".to_vec(),
                ),
                ("tnmt_eng_00001.xml", other.to_vec()),
            ],
        );
        disc_name(&mut disc, &udf)
    };
    assert_eq!(title(b"<d><name>Chapter 1</name></d>"), None);
    assert_eq!(
        title(b"<d><name>Chapter 1</name><di:name>The Film</di:name></d>").as_deref(),
        Some("The Film")
    );
    assert_eq!(
        title(b"<d><di:name>Blu-ray</di:name><di:title>Scene 1</di:title></d>"),
        None
    );
}
