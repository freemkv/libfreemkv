use super::*;

// A file of `size` bytes, with the contents of `host`.
fn file_node(name: &str, host: PathBuf, size: u64) -> FileNode {
    FileNode {
        name: name.into(),
        disc_path: format!("/{name}"),
        host,
        size,
        mtime: None,
        icb_lba: 0,
        unique_id: 0,
        extents: Vec::new(),
    }
}

// A folder with these files, of one byte each, and the folders they are in.
fn folder(files: &[&str]) -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    for name in files {
        let path = tmp.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"x").unwrap();
    }
    tmp
}

// A file longer than one descriptor can state is cut at a whole sector.
#[test]
fn a_file_past_the_ad_ceiling_splits_on_a_block_boundary() {
    let mut f = file_node("BIG.M2TS", PathBuf::new(), MAX_AD_BYTES + 4096);
    let end = place_file(&mut f, 1000).unwrap();
    let second = 1000 + (MAX_AD_BYTES / SECTOR as u64) as u32;
    let got: Vec<_> = f.extents.iter().map(|e| (e.lba, e.bytes)).collect();
    assert_eq!(got, [(1000, MAX_AD_BYTES as u32), (second, 4096)]);
    assert_eq!(MAX_AD_BYTES % SECTOR as u64, 0);
    assert!(got[0].1 <= 0x3FFF_FFFF);
    assert_eq!(end, second + 2);
}

// The list of a wide folder takes sectors of its own, beside one for each File Entry and two for
// the File Set Descriptor and its terminator.
#[test]
fn metadata_block_count_includes_the_fid_list_sectors() {
    let mut root = dir_node("", Vec::new());
    root.files = (0..300)
        .map(|i| {
            let name = format!("A_REASONABLY_LONG_FILENAME_{i:04}.M2TS");
            file_node(&name, PathBuf::new(), 0)
        })
        .collect();
    let list = dir_bytes(&root.dirs, &root.files).div_ceil(SECTOR) as u64;
    assert!(list > 1);
    assert_eq!(metadata_block_count(&root), 2 + 301 + list);
}

#[test]
fn an_empty_file_gets_no_extents() {
    let mut f = file_node("EMPTY", PathBuf::new(), 0);
    assert_eq!(place_file(&mut f, 500).unwrap(), 500);
    assert!(f.extents.is_empty());
}

// Two names that the reader takes for one: it trims spaces, and no letter's case counts.
#[test]
fn two_names_the_reader_cannot_tell_apart_are_refused() {
    for (one, two) in [
        ("BDMV/STREAM/00000.m2ts", "BDMV/STREAM/ 00000.m2ts"),
        ("BDMV/STREAM/A.M2TS", "BDMV/STREAM/ a.M2TS"),
    ] {
        let got = plan(folder(&[one, two]).path());
        let Err(Error::NameCollision { path }) = &got else {
            panic!("{two:?}: {got:?}");
        };
        // The path is the one it would read back as.
        let read = two.replace(' ', "");
        assert!([one, &read].contains(&&path[1..]), "{path}");
    }
}

// A folder is known by the name that it reads back as too.
#[test]
fn a_3d_folder_is_refused_by_the_name_that_it_reads_back_as() {
    let tmp = folder(&["BDMV/STREAM/ SSIF/00000.ssif"]);
    let got = plan(tmp.path()).map(|_| ());
    assert!(
        matches!(got, Err(Error::DirImageSsifUnsupported)),
        "{got:?}"
    );
}

// A name has up to 255 bytes on the disc, the first of them its compression ID.
#[test]
fn a_name_may_fill_its_length_byte_and_no_more() {
    for (letters, fits) in [(254, true), (255, false)] {
        let name = "a".repeat(letters);
        assert_eq!(
            crate::dirimage::encode::encode_cs0(&name).len(),
            letters + 1
        );
        let tmp = folder(&[&format!("BDMV/STREAM/{name}")]);
        match plan(tmp.path()) {
            Ok(_) if fits => {}
            Err(Error::DirNameTooLong { .. }) if !fits => {}
            got => panic!("{letters}: {got:?}"),
        }
    }
}

// A folder's link count, its subfolders and one, has 16 bits.
#[test]
fn the_subdir_cap_refuses_a_folder_with_too_many_subdirectories() {
    let tmp = tempfile::tempdir().unwrap();
    for i in 0..=MAX_SUBDIRS {
        std::fs::create_dir(tmp.path().join(format!("d{i}"))).unwrap();
    }
    let got = plan(tmp.path());
    assert!(
        matches!(&got, Err(Error::DirImageFanout { path }) if path == "/"),
        "{got:?}"
    );
}

// The entry that reaches `MAX_ENTRIES` is taken, one past it refused.
#[test]
fn the_entry_cap_refuses_the_entry_past_max_entries() {
    let tmp = folder(&["a.bin"]);
    let mut at_cap = MAX_ENTRIES - 1;
    assert!(walk(tmp.path(), "/", 0, &mut at_cap).is_ok());
    let mut past = MAX_ENTRIES;
    let got = walk(tmp.path(), "/", 0, &mut past).map(|_| ());
    assert!(matches!(got, Err(Error::DirImageTooLarge)), "{got:?}");
}

// Exactly MAX_DEPTH levels below the root are accepted.
#[test]
fn the_nesting_cap_accepts_exactly_max_depth() {
    for (levels, fits) in [(MAX_DEPTH as usize, true), (MAX_DEPTH as usize + 1, false)] {
        let tmp = tempfile::tempdir().unwrap();
        let deep = format!("BDMV{}", "/d".repeat(levels - 1));
        std::fs::create_dir_all(tmp.path().join(deep)).unwrap();
        match plan(tmp.path()) {
            Ok(_) if fits => {}
            Err(Error::DirImageTooLarge) if !fits => {}
            got => panic!("{levels}: {got:?}"),
        }
    }
}

// A folder name is the user's, and reaches the log: control characters are escaped.
#[cfg(unix)]
#[test]
fn omitted_names_are_escaped_in_the_log() {
    let tmp = folder(&["BDMV/index.bdmv", "t/f"]);
    let link = tmp.path().join("BDMV/a\u{1b}[2Jb");
    std::os::unix::fs::symlink(tmp.path().join("t"), link).unwrap();
    let (got, events) = crate::testlog::capture(|| plan(tmp.path()));
    got.expect("plan");
    let path = events
        .iter()
        .find(|e| e.level == tracing::Level::WARN)
        .and_then(|e| e.field("path"))
        .expect("the omitted link is warned about");
    assert!(!path.contains('\u{1b}'), "{path:?}");
}

#[test]
fn host_artefacts_are_left_out_of_the_plan() {
    let tmp = folder(&[
        "BDMV/index.bdmv",
        "BDMV/.DS_Store",
        "BDMV/PLAYLIST/._00000.mpls",
        "BDMV/STREAM/00000.m2ts.partial",
        "BDMV/STREAM/00000.m2ts",
    ]);
    let planned = plan(tmp.path()).expect("plan");
    let paths: Vec<&str> = (files(&planned.root).iter())
        .map(|f| f.disc_path.as_str())
        .collect();
    assert_eq!(paths, ["/BDMV/index.bdmv", "/BDMV/STREAM/00000.m2ts"]);
}

// Reading a directory fails with neither "not found" nor "permission denied", whoever runs this.
#[cfg(unix)]
#[test]
fn an_ifo_or_backup_that_fails_to_read_is_reported() {
    let tmp = tempfile::tempdir().unwrap();
    let blank = tmp.path().join("VTS_01_0.IFO");
    std::fs::write(&blank, [0u8; 2048]).unwrap();
    let bad = tmp.path().to_path_buf();
    for (ifo, bup) in [(&blank, &bad), (&bad, &blank)] {
        let mut dir = dir_node("VIDEO_TS", Vec::new());
        dir.files = vec![
            file_node("VTS_01_0.IFO", ifo.clone(), 2048),
            file_node("VTS_01_0.BUP", bup.clone(), 2048),
        ];
        let got = place_video_ts(&mut dir, 0);
        assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
    }
}

#[test]
fn an_unreadable_folder_is_named_in_the_log() {
    let missing = folder(&[]).path().join("fmkv-missing");
    let (got, events) = crate::testlog::capture(|| walk(&missing, "", 0, &mut 0));
    assert!(matches!(got, Err(Error::Read(_))));
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.field("path").is_some_and(|p| p.contains("fmkv-missing"))),
        "{events:?}"
    );
}

// An empty directory called `name` holding `dirs`.
fn dir_node(name: &str, dirs: Vec<DirNode>) -> DirNode {
    DirNode {
        name: name.into(),
        icb_lba: 0,
        parent_icb_lba: 0,
        data_lba: 0,
        data_bytes: 0,
        unique_id: 0,
        dirs,
        files: Vec::new(),
    }
}

// The reader stops at its own count of directory sectors, well inside the byte limit on
// metadata.
#[test]
fn more_directory_sectors_than_the_reader_takes_are_refused() {
    let long = "a".repeat(250);
    let wide = || {
        let leaves = (0..2_940).map(|_| dir_node(&long, Vec::new())).collect();
        dir_node("d", leaves)
    };
    let root = dir_node("", (0..5).map(|_| wide()).collect());
    assert_eq!(metadata_block_count(&root), 31_509);
    let got = check_footprint(&root);
    assert!(matches!(got, Err(Error::DirImageTooLarge)), "{got:?}");
    assert!(check_footprint(&dir_node("", vec![wide()])).is_ok());
}

// The cap holds over all levels: names read but not yet planned are counted.
#[test]
fn names_read_but_not_yet_planned_count_against_the_cap() {
    let tmp = folder(&["b", "c", &format!("a/{}", "x".repeat(255))]);
    let mut entries = MAX_ENTRIES - 3;
    let got = walk(tmp.path(), "/", 0, &mut entries).map(|_| ());
    assert!(matches!(got, Err(Error::DirImageTooLarge)), "{got:?}");
}

// The second part of a short title set is placed by its own pack: a failed read of that is an
// error, not a guess.
#[cfg(unix)]
#[test]
fn a_part_that_fails_to_read_is_reported() {
    let tmp = tempfile::tempdir().unwrap();
    // A title set of 201 sectors, its title VOBs one sector past the IFO.
    let mut head = vec![0u8; 2048];
    head[..12].copy_from_slice(b"DVDVIDEO-VTS");
    head[0x0F] = 201;
    head[0xC7] = 1;
    let ifo = tmp.path().join("VTS_01_0.IFO");
    std::fs::write(&ifo, head).unwrap();
    let mut dir = dir_node("VIDEO_TS", Vec::new());
    dir.files = vec![
        file_node("VTS_01_0.IFO", ifo, 2048),
        file_node("VTS_01_1.VOB", tmp.path().join("VTS_01_1.VOB"), 3 * 2048),
        file_node("VTS_01_2.VOB", tmp.path().to_path_buf(), 100 * 2048),
    ];
    let got = place_video_ts(&mut dir, 0);
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
}
