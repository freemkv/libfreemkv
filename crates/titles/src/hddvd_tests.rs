use super::*;
use crate::test_util::hddvd::*;
use crate::testlog::CapturedEvent;
use udf::Fault;
use udf::fixture::*;

fn scan(reader: &mut dyn SectorRead, fs: &UdfFs) -> Vec<DiscTitle> {
    scan_hddvd_titles(reader, fs).expect("scan")
}

fn parse_xpl_titles(xpl: &[u8]) -> Vec<XplTitle> {
    parse_xpl(xpl).unwrap_or_default()
}

fn names(titles: &[DiscTitle]) -> Vec<&str> {
    titles.iter().map(|t| t.playlist.as_str()).collect()
}

fn extents_of(t: &DiscTitle) -> Vec<(u32, u32)> {
    let pair = |e: &Extent| (e.start_lba, e.sector_count);
    t.extents.iter().map(pair).collect()
}

// What `f` returns, and the warnings it gives.
fn warnings<T>(f: impl FnOnce() -> T) -> (T, Vec<CapturedEvent>) {
    let (out, mut events) = crate::testlog::capture(f);
    events.retain(|e| e.target == "titles" && e.level == tracing::Level::WARN);
    (out, events)
}

// A VTI with each name, NUL-terminated, at its offset.
fn vti_at(names: &[(usize, &str)]) -> Vec<u8> {
    let mut vti = HDDVD_VTI_MAGIC.to_vec();
    for &(at, name) in names {
        vti.resize(vti.len().max(at + 0x100), 0);
        vti[at..at + name.len()].copy_from_slice(name.as_bytes());
    }
    vti
}

// A VTI whose clip table lists `names`.
fn vti(names: &[&str]) -> Vec<u8> {
    let at = |i| 0x242 + i * VTI_CLIP_ENTRY_STRIDE;
    let names: Vec<_> = (0..).map(at).zip(names.iter().copied()).collect();
    vti_at(&names)
}

// The clips `evos` (name, sectors, data LBA), the File Entry of the first at 100, and a VTI that
// lists `order`.
fn lay_with_vti(disc: &mut MemDisc, order: &[&str], evos: &[(&str, u32, u32)]) {
    let mut files = evo_files(evos);
    files.push(file_with("HVA00001.VTI", 90, 4000, vti(order), true));
    lay_hddvd_clips(disc, files);
}

#[test]
fn without_a_playlist_or_vti_each_clip_is_a_title() {
    let mut disc = MemDisc::new();
    let clips = [
        ("FEATURE_1.EVO", 2000, 5000),
        ("FEATURE_2.EVO", 1800, 9000),
        ("TRAILER.EVO", 300, 12000),
    ];
    let fs = make_hddvd_fs(&mut disc, &clips);
    let titles = scan(&mut disc, &fs);
    assert_eq!(names(&titles), clips.map(|c| c.0));
    for (i, (t, (_, sectors, at))) in titles.iter().zip(clips).enumerate() {
        assert_eq!(t.content_format, ContentFormat::MpegPs);
        assert_eq!(extents_of(t), [(PART_START + at, sectors)]);
        assert_eq!(usize::from(t.playlist_id), i);
        assert!(t.selection_evidence.segments.is_empty());
    }
    assert_eq!(titles[0].clips[0].clip_id, "FEATURE_1");
}

#[test]
fn the_vti_clip_table_gives_the_authored_order() {
    let table = [
        "DELOGO.EVO",
        "FEATURE_1.EVO",
        "FEATURE_2.EVO",
        "TRAILER.EVO",
    ];
    assert_eq!(parse_vti_clip_order(&vti(&table)), table);
    // A name outside the table, before it.
    let stray = vti_at(&[(0x100, "STRAY.EVO"), (0x242, "A.EVO"), (0x382, "B.EVO")]);
    assert_eq!(parse_vti_clip_order(&stray), ["A.EVO", "B.EVO"]);
    // Of two groups of one size the first counts, on every run.
    let tie = vti_at(&[
        (0x142, "A1.EVO"),
        (0x150, "B1.EVO"),
        (0x282, "A2.EVO"),
        (0x290, "B2.EVO"),
    ]);
    for _ in 0..20 {
        assert_eq!(parse_vti_clip_order(&tie), ["A1.EVO", "A2.EVO"]);
    }
    let many = vti(&vec!["X.EVO"; MAX_VTI_HITS + 50]);
    assert_eq!(parse_vti_clip_order(&many).len(), MAX_VTI_HITS);
}

#[test]
fn what_is_no_clip_name_is_not_read_from_a_vti() {
    for (what, rest) in [
        ("a name cut by the end", &b"\0TRAILER.EVO"[..]),
        ("a name without a NUL", b"FEATURE.EVO\x01\0\0\0\0\0\0\0\0"),
        ("another extension", b"\0HELLO\0HELLO\0HELLO\0"),
        ("a name shorter than an extension", b" AB\0"),
        ("an extension without a name", b"\0.EVO\0"),
    ] {
        let vti = [HDDVD_VTI_MAGIC, rest].concat();
        assert!(parse_vti_clip_order(&vti).is_empty(), "{what}");
    }
    let mut other_file = vti(&["A.EVO"]);
    other_file[0] = b'X';
    assert!(parse_vti_clip_order(&other_file).is_empty());
}

#[test]
fn the_parts_of_a_feature_are_known_by_their_names() {
    for name in [
        "FEATURE_1.EVO",
        "FEATURE_2.EVO",
        "feature.EVO",
        "feature_Divide.EVO",
        "PEVOB_1.EVO",
        "pevob_2.evo",
    ] {
        assert!(is_feature_clip(name), "{name}");
    }
    for name in [
        "FEATURETTE.EVO",
        "featurette_1.evo",
        "PEVOB_.EVO",
        "PEVOB_MENU.EVO",
        "TRAILER.EVO",
        "DLS_01.EVO",
        "EPK.EVO",
    ] {
        assert!(!is_feature_clip(name), "{name}");
    }
}

// The parts play in the authored order, each once; every other clip keeps its own title.
#[test]
fn a_split_feature_is_one_title() {
    let mut disc = MemDisc::new();
    lay_with_vti(
        &mut disc,
        &[
            "FEATURE_2.EVO",
            "FEATURE_1.EVO",
            "FEATURE_2.EVO",
            "FEATURETTE.EVO",
            "TRAILER.EVO",
        ],
        &[
            ("FEATURE_1.EVO", 10, 5000),
            ("FEATURE_2.EVO", 6, 8000),
            ("TRAILER.EVO", 2, 12000),
            ("FEATURETTE.EVO", 3, 13000),
        ],
    );
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let titles = scan(&mut disc, &fs);
    assert_eq!(names(&titles), ["FEATURE", "TRAILER.EVO", "FEATURETTE.EVO"]);
    let feature = &titles[0];
    assert_eq!(
        extents_of(feature),
        [(PART_START + 8000, 6), (PART_START + 5000, 10)]
    );
    assert_eq!(feature.size_bytes, 16 * 2048);
    let clips: Vec<_> = feature.clips.iter().map(|c| c.clip_id.as_str()).collect();
    assert_eq!(clips, ["FEATURE_2", "FEATURE_1"]);
    assert_eq!(extents_of(&titles[2]), [(PART_START + 13000, 3)]);
    let ids: Vec<u16> = titles.iter().map(|t| t.playlist_id).collect();
    assert_eq!(ids, [0, 1, 2]);
}

// Sizes are the disc's own claims.
#[test]
fn absurd_clip_sizes_saturate() {
    let mut disc = MemDisc::new();
    lay_hddvd_clips(
        &mut disc,
        vec![
            file("FEATURE_1.EVO", 100, 5000, u64::MAX, true),
            file("FEATURE_2.EVO", 101, 8000, u64::MAX, true),
            file_with(
                "HVA00001.VTI",
                90,
                4000,
                vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]),
                true,
            ),
        ],
    );
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let titles = scan(&mut disc, &fs);
    assert_eq!(names(&titles), ["FEATURE"]);
    assert_eq!(titles[0].size_bytes, u64::MAX);
}

// Composed around it, the feature would be short by the lost part. The other clips stand alone.
#[test]
fn a_feature_with_a_lost_part_is_not_composed() {
    // A part that was never recorded (ECMA-167 4/14.14.1.1, type 1), then the rest.
    let mut hole = build_file_icb_ads(&[(7999, 2048), (8000, 6 * 2048)], false);
    hole[219] |= 0x40;
    let at_lba_0 = build_file_icb_ads(&[(0, 10 * 2048), (8000, 4 * 2048)], false);
    for (icb, partition_start, cause) in [
        (hole, PART_START, "never recorded"),
        (
            build_file_icb(0, 8000, true),
            PART_START,
            "no usable extent",
        ),
        // With the partition at 0 the first extent is at LBA 0 of the disc.
        (at_lba_0, 0, "no usable extent"),
        ([0; 2048], PART_START, ""),
    ] {
        let mut disc = MemDisc::new();
        lay_with_vti(
            &mut disc,
            &["FEATURE_1.EVO", "FEATURE_2.EVO", "TRAILER.EVO"],
            &[
                ("FEATURE_1.EVO", 10, 5000),
                ("FEATURE_2.EVO", 6, 8000),
                ("TRAILER.EVO", 2, 12000),
            ],
        );
        disc.put_bytes(PART_START + 101, &icb);
        let mut fs = udf::read_filesystem(&mut disc).expect("fs");
        fs.set_partition_start(partition_start);
        let (titles, warned) = warnings(|| scan(&mut disc, &fs));
        assert_eq!(names(&titles), ["FEATURE_1.EVO", "TRAILER.EVO"], "{cause}");
        let line = warned
            .iter()
            .find(|e| e.field("clip") == Some("\"FEATURE_2.EVO\""))
            .unwrap_or_else(|| panic!("{cause}: {warned:?}"));
        assert!(
            line.field("cause").is_some_and(|c| c.contains(cause)),
            "{line:?}"
        );
    }

    let mut disc = MemDisc::new();
    lay_with_vti(
        &mut disc,
        &["FEATURE_1.EVO", "FEATURE_2.EVO"],
        &[("FEATURE_1.EVO", 200, 5000)],
    );
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let (titles, warned) = warnings(|| scan(&mut disc, &fs));
    assert_eq!(names(&titles), ["FEATURE_1.EVO"]);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("clip"), Some("\"feature_2.evo\""));
}

#[test]
fn a_plan_short_of_data_at_lba_0_is_none() {
    assert_eq!(whole_extents(&[(0, 10), (500, 4)]), None);
    assert_eq!(whole_extents(&[(0, 0)]), None);
    // Without sectors nothing is missing.
    let whole = whole_extents(&[(0, 0), (500, 4)]).expect("a plan");
    assert_eq!(whole.len(), 1);
}

#[test]
fn a_vti_is_known_by_its_extension() {
    let order = vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    let mut files = evo_files(&[("FEATURE_1.EVO", 10, 5000), ("FEATURE_2.EVO", 6, 8000)]);
    files.push(file_with("IMPOSTER.DAT", 90, 4000, order, true));
    let mut disc = MemDisc::new();
    lay_hddvd_clips(&mut disc, files);
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let titles = scan(&mut disc, &fs);
    assert_eq!(names(&titles), ["FEATURE_1.EVO", "FEATURE_2.EVO"]);
}

#[test]
fn a_vti_without_a_clip_table_is_logged() {
    let mut disc = MemDisc::new();
    lay_with_vti(&mut disc, &[], &[("A.EVO", 1, 5000)]);
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let (_, warned) = warnings(|| scan(&mut disc, &fs));
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("vti"), Some("\"HVA00001.VTI\""));
    assert!(warned[0].message().contains("no clip table"));
}

#[test]
fn an_unreadable_vti_leaves_the_clips_and_is_logged() {
    let faulty = |fault| {
        let mut disc = MemDisc::new();
        let parts = ["FEATURE_1.EVO", "FEATURE_2.EVO"];
        let evos = [(parts[0], 10, 5000), (parts[1], 6, 8000)];
        lay_with_vti(&mut disc, &parts, &evos);
        let fs = udf::read_filesystem(&mut disc).expect("fs");
        (FaultyDisc::new(disc, &[PART_START + 4000], fault, 0), fs)
    };
    let (mut src, fs) = faulty(Fault::Sector);
    let (titles, warned) = warnings(|| scan(&mut src, &fs));
    assert_eq!(names(&titles), ["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("vti"), Some("\"HVA00001.VTI\""));
    assert!(warned[0].message().contains("unreadable"));
    // A stop is no defect of the disc.
    let (mut src, fs) = faulty(Fault::Ended);
    let res = scan_hddvd_titles(&mut src, &fs);
    assert!(matches!(&res, Err(e) if e.ends(&src)), "{res:?}");
}

// As many extents as one File Entry holds, in each of 18 clips: the last is past the limit.
#[test]
fn the_clips_of_a_scan_hold_a_bounded_number_of_extents() {
    let ads: Vec<(u32, u32)> = (0..229).map(|i| (5000 + 2 * i, 2048)).collect();
    let clips = (0..18)
        .map(|i| file_ads(&format!("C{i:02}.EVO"), 100 + i, &ads, false))
        .collect();
    let mut disc = MemDisc::new();
    lay_hddvd_clips(&mut disc, clips);
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let (titles, warned) = warnings(|| scan(&mut disc, &fs));
    assert_eq!(titles.len(), MAX_HDDVD_EXTENTS / 229);
    assert!(titles.iter().all(|t| t.extents.len() == 229));
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("clip"), Some("\"C17.EVO\""));
    assert_eq!(warned[0].field("cause"), Some("no usable extent"));
}

// The File Entries stand far behind the folder's own list, which is long here.
#[test]
fn clips_past_the_cap_are_left_out_but_not_the_vti_behind_them() {
    let clip = |name: &str, i: u32| file(name, 100_000 + i, 1_000_000 + i * 8, 2048, true);
    let mut files = vec![clip("FEATURE_1.EVO", 0), clip("FEATURE_2.EVO", 1)];
    files.extend(
        (2..)
            .map(|i| clip(&format!("C{i:05}.EVO"), i))
            .take(MAX_HDDVD_CLIPS),
    );
    let order = vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    files.push(file_with("HVA00001.VTI", 90, 4000, order, true));
    let mut disc = MemDisc::new();
    lay_hddvd_clips(&mut disc, files);
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let (titles, warned) = warnings(|| scan(&mut disc, &fs));
    assert_eq!(titles[0].playlist, "FEATURE");
    assert_eq!(titles.len(), 1 + MAX_HDDVD_CLIPS - 2);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("surplus"), Some("2"));
}

#[test]
fn a_clip_name_listed_twice_is_one_title() {
    let mut disc = MemDisc::new();
    let fs = make_hddvd_fs(&mut disc, &[("A.EVO", 1, 5000), ("A.EVO", 1, 6000)]);
    let titles = scan(&mut disc, &fs);
    assert_eq!(names(&titles), ["A.EVO"]);
    assert_eq!(extents_of(&titles[0]), [(PART_START + 5000, 1)]);
}

// A size not read at the mount is what the clip's extents hold.
#[test]
fn a_clip_listed_without_its_size_is_sized_from_its_extents() {
    let mut disc = MemDisc::new();
    make_hddvd_fs(
        &mut disc,
        &[("FEATURE_1.EVO", 300, 5000), ("TRAILER.EVO", 60, 12000)],
    );
    let mut src =
        FaultyDisc::new(disc, &[PART_START + 100], Fault::Sector, 0).after(AfterFault::Clears);
    let fs = udf::read_filesystem(&mut src).expect("fs");
    let titles = scan(&mut src, &fs);
    assert_eq!(titles[0].playlist, "FEATURE_1.EVO");
    assert_eq!(titles[0].size_bytes, 300 * 2048);
}

// At the File Entry of the clip, and at the data of the playlist.
#[test]
fn a_stop_ends_the_scan() {
    for at in [100, 4000] {
        let mut disc = MemDisc::new();
        let fs = make_hddvd_fs_xpl(&mut disc, &[("A.EVO", 1, 5000)], SYNTH_XPL.as_bytes());
        let mut src = FaultyDisc::new(disc, &[PART_START + at], Fault::Ended, 0);
        let res = scan_hddvd_titles(&mut src, &fs);
        assert!(matches!(&res, Err(e) if e.ends(&src)), "{at}: {res:?}");
    }
}

#[test]
fn a_playlist_too_large_or_unreadable_is_logged_and_reads_as_absent() {
    let blank = |len| {
        let mut disc = MemDisc::new();
        let fs = make_hddvd_fs_xpl(&mut disc, &[], &vec![b' '; len]);
        (disc, fs)
    };
    let (mut disc, fs) = blank(MAX_XPL_BYTES);
    let read = read_adv_obj_xpl(&mut disc, &fs).expect("read");
    assert_eq!(read.map(|b| b.len()), Some(MAX_XPL_BYTES));

    let (mut disc, fs) = blank(MAX_XPL_BYTES + 1);
    let (read, warned) = warnings(|| read_adv_obj_xpl(&mut disc, &fs).expect("read"));
    assert!(read.is_none());
    assert_eq!(warned[0].field("xpl"), Some("\"VPLST000.XPL\""));
    assert!(warned[0].message().contains("exceeds the parser cap"));

    let (disc, fs) = blank(100);
    let mut src = FaultyDisc::new(disc, &[PART_START + 4000], Fault::Sector, 0);
    let (read, warned) = warnings(|| read_adv_obj_xpl(&mut src, &fs).expect("read"));
    assert!(read.is_none());
    assert_eq!(warned[0].field("xpl"), Some("\"VPLST000.XPL\""));
    assert_eq!(warned[0].field("error"), Some("read failed: Sector"));
}

#[test]
fn the_highest_numbered_playlist_is_used() {
    for (files, want) in [
        (
            &["VPLST090.XPL", "VPLST100.XPL", "VPLST.XPL"][..],
            Some("VPLST100.XPL"),
        ),
        // The first of one number, and one without a number only when it is alone.
        (&["VPLST001.XPL", "VPLST1.XPL"], Some("VPLST001.XPL")),
        (&["VPLST.XPL"], Some("VPLST.XPL")),
        (&["OTHER.XPL"], None),
        (&["VPLST_NOTES.TXT"], None),
    ] {
        let files = (0..)
            .zip(files)
            .map(|(i, name)| file_with(name, 40 + i, 4000 + i * 10, b"x".to_vec(), true))
            .collect();
        let (_, fs) = mount(&dir(
            "",
            10,
            vec![],
            vec![dir("ADV_OBJ", 30, files, vec![])],
        ));
        assert_eq!(playlist_name(&fs), want);
    }
}

#[test]
fn timecodes_count_frames_of_the_time_base() {
    for (timecode, time_base, secs, within) in [
        ("01:37:20:00", 60, 5840.0 * 1.001, 1e-6),
        ("00:48:29:50", 60, (2909.0 + 50.0 / 60.0) * 1.001, 1e-6),
        // Without the hours.
        ("02:05:15", 60, (125.0 + 15.0 / 60.0) * 1.001, 1e-6),
        // No frames a second are taken for one.
        ("00:00:01:03", 0, 4.0, 1e-9),
        // Another base is exact.
        ("00:14:49:00", 50, 889.0, 1e-9),
        // A disc's timecodes against its clips as measured.
        ("00:49:08:40", 60, 2951.604, 0.1),
        ("00:14:49:00", 60, 889.888, 0.1),
        ("00:04:42:00", 60, 282.272, 0.1),
        ("00:02:01:56", 60, 122.064, 0.1),
    ] {
        let got = parse_timecode(timecode, time_base).expect(timecode);
        assert!((got - secs).abs() < within, "{timecode}: {got}");
    }
    assert_eq!(parse_timecode("garbage", 60), None);
    assert_eq!(parse_timecode("", 60), None);
}

#[test]
fn the_time_base_is_that_of_the_title_set() {
    for (attributes, secs) in [
        (r#"timeBase="60fps" tickBase="24fps""#, 10.5 * 1.001),
        (r#"tickBase="60fps""#, 10.5 * 1.001),
        (r#"timeBase="50fps" tickBase="60fps""#, 10.6),
        ("", 10.5 * 1.001),
        (r#"timeBase="fast""#, 10.5 * 1.001),
    ] {
        let xpl = format!(
            r#"<Playlist xmlns="http://www.dvdforum.org/2005/HDDVDVideo/Playlist">
              <TitleSet {attributes}><Title titleDuration="00:00:10:30">
              <PrimaryAudioVideoClip src="A.MAP"/></Title></TitleSet></Playlist>"#
        );
        let got = parse_xpl_titles(xpl.as_bytes())[0].duration_secs;
        assert!((got - secs).abs() < 1e-9, "{attributes}: {got}");
    }
}

#[test]
fn a_clip_source_names_its_evo() {
    for (src, evo) in [
        (
            "file:///dvddisc/HVDVD_TS/FEATURE_1.MAP",
            Some("feature_1.evo"),
        ),
        ("feature.EVO", Some("feature.evo")),
        ("file:///x/feature_Divide.MAP", Some("feature_divide.evo")),
        ("file:///x/", None),
    ] {
        assert_eq!(evo_from_src(src).as_deref(), evo, "{src}");
    }
}

#[test]
fn a_playlist_gives_its_titles_clips_and_chapters() {
    let titles = parse_xpl_titles(SYNTH_XPL.as_bytes());
    let [main, deleted] = &titles[..] else {
        panic!("{titles:?}")
    };
    assert_eq!((main.number, main.name.as_str()), (2, "Main Movie"));
    assert!((main.duration_secs - 5840.0 * 1.001).abs() < 1e-6);
    let clips: Vec<_> = main.clips.iter().map(|c| c.evo.as_str()).collect();
    assert_eq!(clips, ["feature_1.evo", "feature_2.evo"]);
    assert!(main.clips[1].begin_secs > 0.0);
    assert!((main.clips[0].end_secs - main.clips[1].begin_secs).abs() < 1e-6);
    // Only the second clip says where its own media starts.
    assert_eq!(main.clips[0].clip_begin_secs, None);
    assert_eq!(main.clips[1].clip_begin_secs, Some(0.0));
    assert_eq!(main.chapters.len(), 2);
    assert!((main.chapters[1] - 220.5 * 1.001).abs() < 1e-6);
    assert_eq!(deleted.name, "Deleted Scenes - Veronica Past");
    assert_eq!(deleted.clips.len(), 1);
    assert_eq!(deleted.clips[0].evo, "del5_veronicapast.evo");
}

// `[HD]` §4.4.2 Table 4-13 (Encapsulation Format for Hash): "AACS", type 12h, reserved,
// Nfs at bytes 7..11, the 272-byte Resource File Name field, the data, a Hash Pointer.
fn arf(kind: u8, data: &[u8]) -> Vec<u8> {
    let mut v = b"AACS".to_vec();
    v.extend_from_slice(&[kind, 0, 0]);
    v.extend_from_slice(&(data.len() as u32).to_be_bytes());
    v.extend_from_slice(b"VPLST000.XPL.AACS");
    v.resize(ARF_HEADER_LEN, 0);
    v.extend_from_slice(data);
    v.extend_from_slice(&1u32.to_be_bytes());
    v
}

#[test]
fn a_wrapped_or_utf16_playlist_reads_as_the_plain_one() {
    let plain = parse_xpl_titles(SYNTH_XPL.as_bytes());
    assert_eq!(plain.len(), 2);
    let utf16 = |bom: [u8; 2], unit: fn(u16) -> [u8; 2]| {
        let mut xpl = bom.to_vec();
        xpl.extend(SYNTH_XPL.encode_utf16().flat_map(unit));
        xpl
    };
    // Tags in comments and processing instructions are not nested elements.
    let fake = "<a>".repeat(MAX_XPL_DEPTH + 10);
    let commented = format!("?>\n<!-- {fake} -->\n<?authoring {fake} ?>");
    for (what, xpl) in [
        ("ARF, hash", arf(0x12, SYNTH_XPL.as_bytes())),
        ("ARF, MAC", arf(0x02, SYNTH_XPL.as_bytes())),
        ("ARF, not protected", arf(0x21, SYNTH_XPL.as_bytes())),
        ("UTF-16LE", utf16([0xFF, 0xFE], u16::to_le_bytes)),
        ("UTF-16BE", utf16([0xFE, 0xFF], u16::to_be_bytes)),
        (
            "commented",
            SYNTH_XPL.replacen("?>", &commented, 1).into_bytes(),
        ),
    ] {
        assert_eq!(parse_xpl_titles(&xpl), plain, "{what}");
    }
}

#[test]
fn an_arf_claiming_more_data_than_it_has_is_cut() {
    let mut v = arf(0x12, b"<x/>");
    v[7..11].copy_from_slice(&u32::MAX.to_be_bytes());
    assert_eq!(arf_resource(&v), Some(&v[ARF_HEADER_LEN..]));
}

#[test]
fn what_is_no_playlist_gives_no_titles_and_is_logged() {
    for (what, xpl, warns) in [
        ("text", b"not xml at all".to_vec(), 1),
        ("bytes", vec![0xFF, 0x00, 0x01, 0x02], 1),
        ("tags that do not match", b"<a><b></a>".to_vec(), 1),
        ("encrypted", arf(0x11, SYNTH_XPL.as_bytes()), 1),
        // The parser would recurse into it and overflow the stack.
        (
            "deep",
            [b"<n>".repeat(50_000), b"</n>".repeat(50_000)].concat(),
            1,
        ),
        ("just too deep", b"<n>".repeat(MAX_XPL_DEPTH + 1), 1),
        ("no titles", b"<Playlist></Playlist>".to_vec(), 0),
    ] {
        let (titles, warned) = warnings(|| parse_xpl_titles(&xpl));
        assert!(titles.is_empty(), "{what}");
        assert_eq!(warned.len(), warns, "{what}: {warned:?}");
    }
}

#[test]
fn the_parser_gets_no_xml_past_its_limits() {
    let tags = |n: usize, tag: &str| format!("<r>{}</r>", tag.repeat(n));
    let attributes = |name: &str| -> String {
        let attribute = |i| format!(" {name}{i}=\"b\"");
        format!("<r{}/>", (0..300).map(attribute).collect::<String>())
    };
    let over = MAX_XPL_DEPTH + 10;
    for (what, xml, within) in [
        ("a playlist", SYNTH_XPL.to_string(), true),
        ("nested elements", tags(over, "<a>"), false),
        // `/>` in a value does not close the element.
        ("nested, with values", tags(over, "<n a=\"/>\">"), false),
        (
            "nested behind a comment that opens with >",
            format!(
                "{}<!-->{}-->",
                "<a>".repeat(MAX_XPL_DEPTH),
                "</a>".repeat(MAX_XPL_DEPTH)
            )
            .repeat(2),
            false,
        ),
        (
            "nested, with values in single quotes",
            tags(over, "<n a='/>'>"),
            false,
        ),
        // Tags in CDATA are text: they neither open an element nor close one.
        (
            "open tags in CDATA",
            format!("<r><![CDATA[{}]]></r>", "<a>".repeat(over)),
            true,
        ),
        (
            "nested around close tags in CDATA",
            format!(
                "{}<![CDATA[{}]]>",
                "<a>".repeat(MAX_XPL_DEPTH),
                "</a>".repeat(MAX_XPL_DEPTH)
            )
            .repeat(2),
            false,
        ),
        ("attributes", attributes("a"), false),
        ("namespaces of one element", attributes("xmlns:n"), false),
        ("namespaces of many", tags(300, "<a xmlns:n=\"b\"/>"), false),
        (
            "equals signs in a value",
            format!("<r a=\"{}\"/>", "=".repeat(300)),
            true,
        ),
    ] {
        assert_eq!(xpl_within_limits(&xml), within, "{what}");
    }
}

// `nesting` titles in one another around `clips` and `chapters`, which all of them then have.
fn nested_title_xpl(nesting: usize, clips: usize, chapters: usize) -> Vec<u8> {
    let clip = r#"<PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:01:00" src="A.EVO"/>"#;
    let chapter = r#"<Chapter titleTimeBegin="00:00:01:00"/>"#;
    format!(
        "<Playlist><TitleSet>{}{}{}{}</TitleSet></Playlist>",
        "<Title>".repeat(nesting),
        clip.repeat(clips),
        chapter.repeat(chapters),
        "</Title>".repeat(nesting)
    )
    .into_bytes()
}

#[test]
fn titles_clips_and_chapters_are_capped() {
    let title = r#"<Title><PrimaryAudioVideoClip src="A.EVO"/></Title>"#;
    let xpl = format!(
        "<Playlist>{}</Playlist>",
        title.repeat(MAX_XPL_TITLES + 500)
    );
    assert_eq!(parse_xpl_titles(xpl.as_bytes()).len(), MAX_XPL_TITLES);

    for (clips, chapters) in [
        (MAX_XPL_CLIPS_PER_TITLE, 1),
        (MAX_XPL_CLIPS_PER_TITLE + 1, 1),
        (1, MAX_XPL_CHAPTERS_PER_TITLE + 500),
    ] {
        let titles = parse_xpl_titles(&nested_title_xpl(25, clips, chapters));
        assert_eq!(titles.len(), 25);
        for t in titles {
            assert_eq!(t.clips.len(), clips.min(MAX_XPL_CLIPS_PER_TITLE));
            assert_eq!(t.chapters.len(), chapters.min(MAX_XPL_CHAPTERS_PER_TITLE));
            assert_eq!(t.complete, clips <= MAX_XPL_CLIPS_PER_TITLE);
        }
    }
}

#[test]
fn a_title_is_named_by_its_display_name_or_id() {
    for (attributes, name) in [
        (r#"id="Bonus3""#, "Bonus3"),
        (r#"id="Bonus3" displayName="A&#x9B;2J""#, "A2J"),
    ] {
        let xpl = format!(
            r#"<Playlist><Title {attributes}><PrimaryAudioVideoClip src="a.evo"/></Title></Playlist>"#
        );
        assert_eq!(parse_xpl_titles(xpl.as_bytes())[0].name, name);
    }
}

// The title of one `<PrimaryAudioVideoClip>` for each of `clips`, its attributes.
fn title_of_clips(clips: &[&str]) -> XplTitle {
    let clips: String = clips
        .iter()
        .map(|attributes| format!("<PrimaryAudioVideoClip {attributes}/>"))
        .collect();
    let xpl = format!(
        r#"<Playlist><Title titleNumber="1" titleDuration="00:00:10:00">{clips}</Title></Playlist>"#
    );
    parse_xpl_titles(xpl.as_bytes()).remove(0)
}

// A clip without both its title times, the end after the begin, has no exact length.
#[test]
fn a_clip_without_title_times_leaves_its_title_incomplete() {
    for (times, complete) in [
        (
            r#"titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:05:00""#,
            true,
        ),
        (r#"titleTimeBegin="00:00:00:00""#, false),
        (r#"titleTimeEnd="00:00:05:00""#, false),
        (
            r#"titleTimeBegin="00:00:xx:00" titleTimeEnd="00:00:05:00""#,
            false,
        ),
        (r#"titleTimeBegin="00:00:00:00" titleTimeEnd="bad""#, false),
        (
            r#"titleTimeBegin="00:10:00:00" titleTimeEnd="00:05:00:00""#,
            false,
        ),
        (
            r#"titleTimeBegin="00:00:05:00" titleTimeEnd="00:00:05:00""#,
            false,
        ),
    ] {
        let t = title_of_clips(&[&format!(r#"{times} src="A.MAP""#)]);
        assert_eq!(t.clips.len(), 1, "{times}");
        assert_eq!(t.complete, complete, "{times}");
    }
}

#[test]
fn a_clip_naming_no_evo_leaves_its_title_incomplete_and_is_logged() {
    let times = r#"titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:05:00""#;
    let (named, nameless) = (
        format!(r#"{times} src="file:///x/A.MAP""#),
        format!(r#"{times} src="file:///x/""#),
    );
    let (t, warned) = warnings(|| title_of_clips(&[&named, &nameless]));
    assert_eq!(t.clips.len(), 1);
    assert!(!t.complete);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("nameless"), Some("1"));
    assert_eq!(warned[0].field("title"), Some("1"));
}

// A title is incomplete for its own clips only.
#[test]
fn clips_say_where_their_media_starts_and_titles_stand_alone() {
    let xpl = br#"<Playlist><TitleSet timeBase="60fps">
        <Title titleNumber="1" titleDuration="00:00:10:00">
          <PrimaryAudioVideoClip titleTimeBegin="00:00:05:00" titleTimeEnd="00:00:10:00" clipTimeBegin="00:01:00:00" src="file:///x/A.MAP"/>
          <PrimaryAudioVideoClip titleTimeBegin="00:00:10:00" titleTimeEnd="00:00:12:00" src="file:///x/"/>
        </Title>
        <Title titleNumber="2" titleDuration="00:00:10:00">
          <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:10:00" src="file:///x/B.MAP"/>
        </Title></TitleSet></Playlist>"#;
    let titles = parse_xpl_titles(xpl);
    let complete: Vec<bool> = titles.iter().map(|t| t.complete).collect();
    assert_eq!(complete, [false, true]);
    let begin = titles[0].clips[0].clip_begin_secs.expect("clipTimeBegin");
    assert!((begin - 60.0 * 1.001).abs() < 1e-6, "{begin}");
    assert_eq!(titles[1].clips[0].clip_begin_secs, None);
}

// The clips a, b and c of 1000, 2000 and 3000 bytes at LBA 1, 2 and 3 to 5, and one that cannot
// be read.
fn disc_clips() -> EvoClips<'static> {
    let clip = |name, bytes, lbas: std::ops::Range<u32>| {
        let extents = lbas.map(|lba| crate::test_util::extent(lba, 1)).collect();
        Some(EvoClip {
            name,
            bytes,
            extents,
        })
    };
    HashMap::from([
        ("a.evo", clip("A.EVO", 1000, 1..2)),
        ("b.evo", clip("B.EVO", 2000, 2..3)),
        ("c.evo", clip("C.EVO", 3000, 3..6)),
        ("bad.evo", None),
    ])
}

// Three seconds of `evo` at `begin_secs` of the title.
fn xpl_clip(evo: &str, begin_secs: f64, clip_begin_secs: Option<f64>) -> XplClip {
    XplClip {
        evo: evo.to_string(),
        begin_secs,
        end_secs: begin_secs + 3.0,
        clip_begin_secs,
    }
}

fn xpl_title(clips: Vec<XplClip>) -> XplTitle {
    XplTitle {
        number: 7,
        name: "T".to_string(),
        duration_secs: 10.0,
        clips,
        chapters: vec![],
        complete: true,
    }
}

#[test]
fn a_title_naming_a_clip_it_cannot_play_is_dropped() {
    let title = |evo| {
        [xpl_title(vec![
            xpl_clip("a.evo", 0.0, None),
            xpl_clip(evo, 3.0, None),
        ])]
    };
    let (titles, warned) = warnings(|| compose_xpl_titles(&title("gone.evo"), &disc_clips()));
    assert!(titles.is_empty());
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("clip"), Some("\"gone.evo\""));
    // Logged where it could not be read.
    let (titles, warned) = warnings(|| compose_xpl_titles(&title("bad.evo"), &disc_clips()));
    assert!(titles.is_empty() && warned.is_empty(), "{warned:?}");
}

// The data of a clip counts once, in playback order, however often a crafted list names it.
#[test]
fn a_composed_title_joins_its_distinct_clips() {
    let mut clips = vec![xpl_clip("c.evo", 2.0, None), xpl_clip("a.evo", 5.0, None)];
    clips.extend((0..5000).map(|i| xpl_clip("c.evo", 8.0 + f64::from(i), None)));
    clips.push(xpl_clip("b.evo", 6000.0, None));
    let titles = compose_xpl_titles(&[xpl_title(clips)], &disc_clips());
    let [t] = &titles[..] else {
        panic!("{} titles", titles.len())
    };
    assert_eq!(extents_of(t), [(3, 1), (4, 1), (5, 1), (1, 1), (2, 1)]);
    assert_eq!(t.size_bytes, 6000);
    assert_eq!(t.clips.len(), 5003);
    let clip = &t.clips[0];
    assert!(!clip.marks_on_pes_clock);
    assert_eq!(clip.clip_id, "C");
    assert_eq!((clip.in_time, clip.out_time), (90_000, 225_000));
    assert!((clip.duration_secs - 3.0).abs() < 1e-9);
}

#[test]
fn a_reversed_clip_lasts_no_time_and_a_nameless_title_has_its_number() {
    let mut title = xpl_title(vec![xpl_clip("a.evo", 9.0, None)]);
    title.clips[0].end_secs = 5.0;
    title.name.clear();
    let titles = compose_xpl_titles(&[title], &disc_clips());
    assert_eq!(titles[0].clips[0].duration_secs, 0.0);
    assert_eq!(titles[0].playlist, "TITLE_7");
}

// Segments are ranges of the clips themselves, not of the title's timeline: every clip has to
// say where it starts, and none may be missing.
#[test]
fn a_composed_title_has_segments_when_all_its_clips_are_exact() {
    for (second, complete, want) in [
        (
            Some(0.0),
            true,
            &[("A", 4_500_000, 4_635_000), ("B", 0, 135_000)][..],
        ),
        (None, true, &[]),
        (Some(0.0), false, &[]),
    ] {
        let title = XplTitle {
            complete,
            ..xpl_title(vec![
                xpl_clip("a.evo", 2.0, Some(100.0)),
                xpl_clip("b.evo", 5.0, second),
            ])
        };
        let titles = compose_xpl_titles(&[title], &disc_clips());
        let segments: Vec<_> = titles[0]
            .selection_evidence
            .segments
            .iter()
            .map(|s| (s.unit.as_str(), s.start, s.end))
            .collect();
        assert_eq!(segments, want);
    }
}

#[test]
fn composed_titles_hold_a_bounded_number_of_extents() {
    let evo = EvoClip {
        name: "A.EVO",
        bytes: 1000 * 2048,
        extents: vec![crate::test_util::extent(1, 1); 1000],
    };
    let evos = HashMap::from([("a.evo", Some(evo))]);
    let xpl_titles: Vec<_> = (0..10)
        .map(|_| xpl_title(vec![xpl_clip("a.evo", 0.0, None)]))
        .collect();
    let titles = compose_xpl_titles(&xpl_titles, &evos);
    let held: usize = titles.iter().map(|t| t.extents.len()).sum();
    assert!(!titles.is_empty());
    assert!(held <= MAX_HDDVD_EXTENTS, "{held}");
}

#[test]
fn the_titles_of_a_disc_are_those_of_its_playlist() {
    let mut disc = MemDisc::new();
    let clips = [
        ("FEATURE_1.EVO", 2000, 5000),
        ("FEATURE_2.EVO", 1800, 9000),
        ("DEL5_VERONICAPAST.EVO", 100, 12000),
    ];
    let fs = make_hddvd_fs_xpl(&mut disc, &clips, SYNTH_XPL.as_bytes());
    let titles = scan(&mut disc, &fs);
    assert_eq!(
        names(&titles),
        ["Main Movie", "Deleted Scenes - Veronica Past"]
    );
    let main = &titles[0];
    assert_eq!(main.playlist_id, 2);
    assert!((main.duration_secs - 5840.0 * 1.001).abs() < 1e-6);
    assert_eq!(
        extents_of(main),
        [(PART_START + 5000, 2000), (PART_START + 9000, 1800)]
    );
    // The second part goes on where the first ends, at 48:29:50.
    assert_eq!(main.clips.len(), 2);
    assert!(main.clips[1].in_time > 100_000_000);
    let chapters: Vec<_> = main.chapters.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(chapters, ["1", "2"]);
    assert_eq!(main.chapters[0].time_secs, 0.0);
    assert!((main.chapters[1].time_secs - 220.5 * 1.001).abs() < 1e-6);
}

#[test]
fn a_playlist_without_a_playable_title_leaves_the_clips() {
    let mut disc = MemDisc::new();
    let xpl = br#"<Playlist><Title><PrimaryAudioVideoClip src="GONE.EVO"/></Title></Playlist>"#;
    let fs = make_hddvd_fs_xpl(&mut disc, &[("REAL.EVO", 100, 5000)], xpl);
    assert_eq!(names(&scan(&mut disc, &fs)), ["REAL.EVO"]);
}

// Its clips are not in order of time, and its frames are exact at a base of 50.
#[test]
fn a_title_without_a_readable_duration_lasts_as_long_as_its_clips() {
    for duration in ["", r#"titleDuration="long""#] {
        let xpl = format!(
            r#"<Playlist><TitleSet timeBase="50fps"><Title titleNumber="3" {duration}>
              <PrimaryAudioVideoClip titleTimeBegin="00:10:00:00" titleTimeEnd="00:30:00:00" src="B.MAP"/>
              <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:10:00:00" src="A.MAP"/>
              </Title></TitleSet></Playlist>"#
        );
        let mut disc = MemDisc::new();
        let clips = [("A.EVO", 1, 5000), ("B.EVO", 2, 6000)];
        let fs = make_hddvd_fs_xpl(&mut disc, &clips, xpl.as_bytes());
        let (titles, warned) = warnings(|| scan(&mut disc, &fs));
        let found: Vec<_> = (titles.iter())
            .map(|t| (t.playlist_id, t.duration_secs))
            .collect();
        assert_eq!(found, [(3, 1800.0)], "{duration}");
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!(warned[0].field("title"), Some("3"));
    }
}

// The clips then stand in for the disc's own titles.
#[test]
fn a_playlist_that_gives_no_title_is_logged_once() {
    let no_xml = "<Playlist>";
    for xpl in ["<Playlist/>", "<Playlist><Title/></Playlist>", no_xml] {
        let mut disc = MemDisc::new();
        let fs = make_hddvd_fs_xpl(&mut disc, &[("REAL.EVO", 100, 5000)], xpl.as_bytes());
        let (titles, warned) = warnings(|| scan(&mut disc, &fs));
        assert_eq!(names(&titles), ["REAL.EVO"], "{xpl}");
        assert_eq!(warned.len(), 1, "{xpl}: {warned:?}");
    }
}

// A playlist that gives titles has no use for the clip table.
#[test]
fn the_vti_is_read_only_when_no_playlist_title_is_composed() {
    let reads_vti = |xpl: &str| {
        let mut clips = evo_files(&[("A.EVO", 1, 5000)]);
        let order = vti(&["A.EVO"]);
        clips.push(file_with("HVA00001.VTI", 90, 4500, order, true));
        let xpl = file_with("VPLST000.XPL", 40, 4000, xpl.into(), true);
        let folders = vec![
            dir("HVDVD_TS", 20, clips, vec![]),
            dir("ADV_OBJ", 30, vec![xpl], vec![]),
        ];
        let (disc, fs) = mount(&dir("", 10, vec![], folders));
        let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
        assert_eq!(scan(&mut src, &fs).len(), 1);
        src.reads.contains(&(PART_START + 4500))
    };
    let title = |src: &str| format!("<Title><PrimaryAudioVideoClip src='{src}'/></Title>");
    assert!(reads_vti(&title("GONE.EVO")));
    assert!(!reads_vti(&title("A.EVO")));
}
