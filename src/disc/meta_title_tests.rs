use super::*;
use crate::halt::Halt;
use crate::udf::fixture::*;

/// Control characters in the disc-authored title never reach a front end,
/// whether raw or written as a character reference.
#[test]
fn read_meta_title_drops_control_characters() {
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
    assert_eq!(
        Disc::read_meta_title(&mut disc, &udf),
        Some("A[2JBC".to_string())
    );
}

/// read_meta_title extracts <di:name> from BDMV/META/DL/*eng*.xml and
/// prefers the English file (meta_title.rs `eng.or_else(first)`).
#[test]
fn read_meta_title_extracts_english_di_name() {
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
    assert_eq!(
        Disc::read_meta_title(&mut disc, &udf),
        Some("My Movie".to_string())
    );
}

/// Entities in <di:name> are decoded.
#[test]
fn read_meta_title_decodes_xml_entities() {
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
    assert_eq!(
        Disc::read_meta_title(&mut disc, &udf),
        Some("Tom & Jerry".to_string())
    );
}

/// The placeholder title "Blu-ray" and empty titles are rejected
/// (meta_title.rs `!title.is_empty() && title != "Blu-ray"`).
#[test]
fn read_meta_title_rejects_placeholder_and_empty() {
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
            Disc::read_meta_title(&mut disc, &udf),
            None,
            "placeholder/empty title must be rejected for body {body:?}"
        );
    }
}

// A non-.xml file must be ignored even if its content looks like valid meta XML: extension
// gating, not content sniffing, decides eligibility.
#[test]
fn read_meta_title_ignores_non_xml_file_regardless_of_content() {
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
        Disc::read_meta_title(&mut disc, &udf),
        None,
        "a non-.xml file must be ignored even if its content looks like valid meta XML"
    );
}

/// No META directory → None.
#[test]
fn read_meta_title_no_meta_dir_is_none() {
    let bdmv = dir("BDMV", 20, vec![], vec![]);
    let (mut disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    assert_eq!(Disc::read_meta_title(&mut disc, &udf), None);
}

// With both bdmt_eng.xml and another language present, English wins regardless of order;
// with no English file the first XML is used.
#[test]
fn read_meta_title_prefers_english_then_falls_back_to_first() {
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
        Disc::read_meta_title(&mut disc, &udf)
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
fn read_meta_title_falls_back_past_an_unusable_english_file() {
    // A placeholder in the English file.
    let mut disc = MemDisc::new();
    let udf = meta_fs(
        &mut disc,
        &[("bdmt_eng.xml", "Blu-ray"), ("bdmt_deu.xml", "Der Film")],
    );
    assert_eq!(
        Disc::read_meta_title(&mut disc, &udf).as_deref(),
        Some("Der Film")
    );
    // An unreadable English file.
    let mut disc = MemDisc::new();
    let udf = meta_fs(
        &mut disc,
        &[("bdmt_eng.xml", "The Film"), ("bdmt_deu.xml", "Der Film")],
    );
    let mut src = FaultyDisc::new(disc, &[PART_START + 50000], bad_sector, 0);
    assert_eq!(
        Disc::read_meta_title(&mut src, &udf).as_deref(),
        Some("Der Film")
    );
}

#[test]
fn a_disc_title_is_cut_to_a_bounded_length() {
    let mut disc = MemDisc::new();
    let name = "A".repeat(10_000);
    let udf = meta_fs(&mut disc, &[("bdmt_eng.xml", name.as_str())]);
    let title = Disc::read_meta_title(&mut disc, &udf).expect("title");
    assert_eq!(title.chars().count(), 255);
}

#[test]
fn a_utf16_disc_title_is_read() {
    let mut disc = MemDisc::new();
    let mut xml = vec![0xFF, 0xFE];
    xml.extend(
        "<x><di:name>The Film</di:name></x>"
            .encode_utf16()
            .flat_map(u16::to_le_bytes),
    );
    let udf = meta_fs_bytes(&mut disc, &[("bdmt_eng.xml", xml)]);
    assert_eq!(
        Disc::read_meta_title(&mut disc, &udf).as_deref(),
        Some("The Film")
    );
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

    let mut src = FaultyDisc::new(disc, &[], bad_sector, 0);
    assert_eq!(Disc::read_meta_title(&mut src, &udf), None);
    let data: std::collections::HashSet<u32> = src
        .reads
        .iter()
        .copied()
        .filter(|&lba| lba >= PART_START + 50000)
        .collect();
    assert!(data.len() <= 96, "{} title files read", data.len());
}

#[test]
fn a_disc_title_is_read_in_every_form_the_labels_read() {
    for body in [
        "<d><di:title>The Film</di:title></d>",
        "<d><name>The Film</name></d>",
        "<d><x:name>The Film</x:name></d>",
        "<d><di:name xml:lang=\"en\">The Film</di:name></d>",
    ] {
        let mut disc = MemDisc::new();
        let udf = meta_fs_bytes(&mut disc, &[("bdmt_eng.xml", body.as_bytes().to_vec())]);
        assert_eq!(
            Disc::read_meta_title(&mut disc, &udf).as_deref(),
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
    assert_eq!(
        Disc::read_meta_title(&mut disc, &udf).as_deref(),
        Some("Der Film")
    );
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
        Disc::read_meta_title(&mut disc, &udf)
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

#[test]
fn a_stop_ends_an_image_scan_at_the_next_read() {
    // Serves `inner`, and asks for a Stop when sector `at` is read.
    struct StopsAt {
        inner: MemDisc,
        at: u32,
        halt: Halt,
        reads: Vec<u32>,
    }
    impl SectorSource for StopsAt {
        fn read_sectors(
            &mut self,
            lba: u32,
            count: u16,
            buf: &mut [u8],
            recovery: bool,
        ) -> Result<usize> {
            self.reads.push(lba);
            if lba == self.at {
                self.halt.cancel();
            }
            self.inner.read_sectors(lba, count, buf, recovery)
        }
    }
    let mut disc = MemDisc::new();
    // "Blu-ray" is a placeholder, so the second file is tried.
    let udf = meta_fs(
        &mut disc,
        &[("bdmt_eng.xml", "Blu-ray"), ("bdmt_deu.xml", "Der Film")],
    );
    let halt = Halt::new();
    let mut src = StopsAt {
        inner: disc,
        at: PART_START + 50000,
        halt: halt.clone(),
        reads: Vec::new(),
    };
    let opts = ScanOptions {
        halt: Some(halt),
        ..Default::default()
    };
    let got = Disc::scan_fs(&mut src, 500_000, &opts, udf);
    assert!(matches!(got, Err(Error::Halted)));
    assert!(!src.reads.contains(&(PART_START + 50010)));
}
