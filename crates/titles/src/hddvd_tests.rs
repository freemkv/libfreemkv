use super::*;
use crate::test_util as parts;
use crate::test_util::hddvd::*;
use udf::Fault;
use udf::fixture::*;

/// HD-DVD's own enumerator yields one title per `.evo`, MpegPs container,
/// with real physical extents (mirrors the BD `.m2ts` extent path).
#[test]
fn scan_hddvd_titles_enumerates_evo_extents() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(
        &mut disc,
        &[("FEATURE.EVO", 2000, 5000), ("BLOOP.EVO", 300, 9000)],
    );
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 2, "one title per .evo clip");
    for t in &titles {
        assert_eq!(
            t.content_format,
            ContentFormat::MpegPs,
            "EVO is a program stream"
        );
        assert_eq!(t.extents.len(), 1);
    }
    let feature = titles.iter().find(|t| t.playlist == "FEATURE.EVO").unwrap();
    assert_eq!(feature.extents[0].start_lba, PART_START + 5000);
    assert_eq!(feature.extents[0].sector_count, 2000);
    assert_eq!(
        feature.clips[0].clip_id, "FEATURE",
        "clip_id drops the extension"
    );
    // An untimed .evo title has no exact content segments.
    assert!(
        titles
            .iter()
            .all(|t| t.selection_evidence.segments.is_empty())
    );
}

// ── VTI playlist parsing + feature composition ────────────────────────

/// Build a synthetic `ADVANCED-VTS` VTI whose clip table lists `clips` in
/// order — one fixed-stride entry each, NUL-terminated name at `entry+0x42`.
fn synthetic_vti(clips: &[&str]) -> Vec<u8> {
    let table_start = 0x200usize;
    let mut v = vec![0u8; table_start + clips.len() * VTI_CLIP_ENTRY_STRIDE];
    v[..HDDVD_VTI_MAGIC.len()].copy_from_slice(HDDVD_VTI_MAGIC);
    for (i, name) in clips.iter().enumerate() {
        let off = table_start + i * VTI_CLIP_ENTRY_STRIDE + 0x42;
        v[off..off + name.len()].copy_from_slice(name.as_bytes());
        // The byte after the name stays 0 (NUL terminator).
    }
    v
}

#[test]
fn parse_vti_clip_order_reads_table_in_authored_order() {
    let vti = synthetic_vti(&[
        "DELOGO.EVO",
        "FEATURE_1.EVO",
        "FEATURE_2.EVO",
        "TRAILER.EVO",
    ]);
    let order = parse_vti_clip_order(&vti);
    assert_eq!(
        order,
        vec![
            "DELOGO.EVO".to_string(),
            "FEATURE_1.EVO".to_string(),
            "FEATURE_2.EVO".to_string(),
            "TRAILER.EVO".to_string(),
        ]
    );
    // A non-VTI blob yields nothing.
    assert!(parse_vti_clip_order(b"not a vti").is_empty());
}

#[test]
fn parse_vti_clip_order_is_deterministic_on_a_bucket_size_tie() {
    // Two equal-size buckets must resolve to the SAME winner every call:
    // `HashMap` iteration is randomized, so `max_by_key` without a
    // deterministic tie-break could pick a different bucket run-to-run.
    let mut vti = vec![0u8; 0x600];
    vti[..HDDVD_VTI_MAGIC.len()].copy_from_slice(HDDVD_VTI_MAGIC);
    let put = |v: &mut Vec<u8>, off: usize, name: &str| {
        v[off..off + name.len()].copy_from_slice(name.as_bytes());
    };
    // Bucket A (residue 0x42): two names at stride 0x140.
    put(&mut vti, 0x142, "A1.EVO");
    put(&mut vti, 0x282, "A2.EVO");
    // Bucket B (residue 0x50): two names — same count, different residue.
    put(&mut vti, 0x150, "B1.EVO");
    put(&mut vti, 0x290, "B2.EVO");

    let first = parse_vti_clip_order(&vti);
    // The tie goes to the bucket with the smallest offset (A).
    assert_eq!(first, vec!["A1.EVO".to_string(), "A2.EVO".to_string()]);
    for _ in 0..20 {
        assert_eq!(
            parse_vti_clip_order(&vti),
            first,
            "tie-break must be deterministic across repeated calls"
        );
    }
    assert!(!first.is_empty());
}

#[test]
fn is_feature_clip_matches_the_feature_naming_variants() {
    // Layer-break split (seen on real discs) and the divide form (also seen on real discs).
    assert!(is_feature_clip("FEATURE_1.EVO"));
    assert!(is_feature_clip("FEATURE_2.EVO"));
    assert!(is_feature_clip("feature.EVO"));
    assert!(is_feature_clip("feature_Divide.EVO"));
    // Extras are not the feature.
    assert!(is_feature_clip("PEVOB_1.EVO"));
    assert!(is_feature_clip("pevob_2.evo"));
    assert!(!is_feature_clip("PEVOB_.EVO"));
    assert!(!is_feature_clip("PEVOB_MENU.EVO"));
    assert!(!is_feature_clip("TRAILER.EVO"));
    assert!(!is_feature_clip("DLS_01.EVO"));
    assert!(!is_feature_clip("EPK.EVO"));
}

// The SECOND size accumulator (feature-part composition, not the XPL path) must also
// saturate a disc-declared size near u64::MAX rather than overflow.
#[test]
fn scan_hddvd_feature_composition_saturates_absurd_disc_declared_sizes() {
    let vti = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    let files = vec![
        file("FEATURE_1.EVO", 100, 5000, u64::MAX, true),
        file("FEATURE_2.EVO", 101, 8000, u64::MAX, true),
        file_with("HVA00001.VTI", 103, 15000, vti, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let (mut disc, udf) = mount(&root);

    let titles =
        scan_hddvd_titles(&mut disc, &udf).expect("a hostile size field must not fail the scan");
    let feat = titles
        .iter()
        .find(|t| t.playlist == "FEATURE")
        .expect("composed feature title");
    assert_eq!(
        feat.size_bytes,
        u64::MAX,
        "the part sizes must saturate at u64::MAX, never wrap to a small number"
    );
}

#[test]
fn scan_hddvd_composes_split_feature_into_one_title() {
    // FEATURE_1 + FEATURE_2 (a layer-break split) plus a TRAILER extra;
    // the scan must JOIN the feature parts into one title and keep the
    // trailer separate.
    let vti = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO", "TRAILER.EVO"]);
    let files = vec![
        file("FEATURE_1.EVO", 100, 5000, 10 * 2048, true),
        file("FEATURE_2.EVO", 101, 8000, 6 * 2048, true),
        file("TRAILER.EVO", 102, 12000, 2 * 2048, true),
        file_with("HVA00001.VTI", 103, 15000, vti, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let (mut disc, udf) = mount(&root);

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    // One composed FEATURE title + the trailer.
    assert_eq!(titles.len(), 2, "feature parts merged, trailer separate");
    let feat = titles
        .iter()
        .find(|t| t.playlist == "FEATURE")
        .expect("composed feature title");
    assert_eq!(feat.clips.len(), 2, "both feature parts recorded");
    assert_eq!(feat.size_bytes, (10 + 6) * 2048, "part sizes summed");
    // Extents concatenated in authored order: FEATURE_1 (lba 5000) then
    // FEATURE_2 (lba 8000) — the movie plays through in order.
    assert_eq!(feat.extents.len(), 2);
    assert_eq!(feat.extents[0].start_lba, PART_START + 5000);
    assert_eq!(feat.extents[0].sector_count, 10);
    assert_eq!(feat.extents[1].start_lba, PART_START + 8000);
    assert_eq!(feat.extents[1].sector_count, 6);
    // The largest title is the whole feature, not just part 1.
    let largest = titles.iter().max_by_key(|t| t.size_bytes).unwrap();
    assert_eq!(largest.playlist, "FEATURE");
    assert!(titles.iter().any(|t| t.playlist == "TRAILER.EVO"));
}

// A split feature with one part carrying an unrecorded extent must not be composed into a
// FEATURE title (would silently play short); other clips stay available on their own.
#[test]
fn scan_hddvd_does_not_compose_a_feature_over_an_unrecorded_part() {
    let vti = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO", "TRAILER.EVO"]);
    let files = vec![
        file("FEATURE_1.EVO", 100, 5000, 10 * 2048, true),
        file("FEATURE_2.EVO", 101, 8000, 6 * 2048, true),
        file("TRAILER.EVO", 102, 12000, 2 * 2048, true),
        file_with("HVA00001.VTI", 103, 15000, vti, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let mut disc = volume(&root);
    // FEATURE_2's ICB (laid at PART_START + 101): an unrecorded 2048-byte
    // extent at LBA 7999, then its real content at 8000.
    let mut icb = build_file_icb(6 * 2048, 8000, false);
    icb[212..216].copy_from_slice(&16u32.to_le_bytes());
    icb[216..220].copy_from_slice(&0x4000_0800u32.to_le_bytes()); // type 1
    icb[220..224].copy_from_slice(&7999u32.to_le_bytes());
    icb[224..228].copy_from_slice(&(6u32 * 2048).to_le_bytes()); // type 0
    icb[228..232].copy_from_slice(&8000u32.to_le_bytes());
    disc.put_bytes(PART_START + 101, &icb);
    let udf = udf::read_filesystem(&mut disc).expect("fs");

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert!(
        !titles.iter().any(|t| t.playlist == "FEATURE"),
        "a feature part with no truthful read plan must not be composed \
             into a title that silently omits it; got {:?}",
        titles
            .iter()
            .map(|t| (&t.playlist, t.extents.len()))
            .collect::<Vec<_>>()
    );
    // The clips that DID resolve are still offered on their own.
    assert!(
        titles.iter().any(|t| t.playlist == "TRAILER.EVO"),
        "refusing the composition must not refuse the healthy clips"
    );
    assert!(
        titles
            .iter()
            .all(|t| t.extents.iter().all(|e| e.start_lba != PART_START + 7999)),
        "no title may read the unrecorded extent"
    );
}

// The refusal above must also be ACCOUNTED, logging the unrecorded extent's own
// cause (not a hardcoded/neighbouring one).
#[test]
fn scan_hddvd_logs_an_unrecorded_feature_part_with_its_own_code() {
    let vti = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    let files = vec![
        file("FEATURE_1.EVO", 100, 5000, 10 * 2048, true),
        file("FEATURE_2.EVO", 101, 8000, 6 * 2048, true),
        file_with("HVA00001.VTI", 103, 15000, vti, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let mut disc = volume(&root);
    // Same crafted ICB as the test above: an unrecorded (type 1) extent
    // ahead of FEATURE_2's real content.
    let mut icb = build_file_icb(6 * 2048, 8000, false);
    icb[212..216].copy_from_slice(&16u32.to_le_bytes());
    icb[216..220].copy_from_slice(&0x4000_0800u32.to_le_bytes());
    icb[220..224].copy_from_slice(&7999u32.to_le_bytes());
    icb[224..228].copy_from_slice(&(6u32 * 2048).to_le_bytes());
    icb[228..232].copy_from_slice(&8000u32.to_le_bytes());
    disc.put_bytes(PART_START + 101, &icb);
    let udf = udf::read_filesystem(&mut disc).expect("fs");

    let (_titles, events) =
        crate::testlog::capture(|| scan_hddvd_titles(&mut disc, &udf).expect("scan"));
    let line = events
        .iter()
        .find(|e| e.field("clip") == Some("\"FEATURE_2.EVO\""))
        .unwrap_or_else(|| panic!("the refused clip must be logged; got {events:?}"));
    assert_eq!(line.target, "titles");
    assert_eq!(line.level, tracing::Level::WARN);
    assert!(
        line.field("cause")
            .is_some_and(|c| c.contains("never recorded")),
        "{line:?}"
    );
}

// The Ok-but-empty twin of the test above: a feature part whose file_extents SUCCEEDS but
// yields nothing usable must also refuse the composition and log it.
#[test]
fn scan_hddvd_does_not_compose_a_feature_over_a_part_with_no_usable_extent() {
    let vti = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO", "TRAILER.EVO"]);
    let files = vec![
        file("FEATURE_1.EVO", 100, 5000, 10 * 2048, true),
        // Size 0 -> `file_extents` returns Ok with a zero-sector AD, which
        // the `sectors > 0 && lba > 0` filter discards. No error is ever
        // returned; the clip simply resolves to nothing.
        file("FEATURE_2.EVO", 101, 8000, 0, true),
        file("TRAILER.EVO", 102, 12000, 2 * 2048, true),
        file_with("HVA00001.VTI", 103, 15000, vti, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let (mut disc, udf) = mount(&root);

    let (titles, events) =
        crate::testlog::capture(|| scan_hddvd_titles(&mut disc, &udf).expect("scan"));

    assert!(
        !titles.iter().any(|t| t.playlist == "FEATURE"),
        "a feature part that resolved to no usable extent must not be \
             composed into a title that silently omits it while claiming the \
             whole feature; got {:?}",
        titles
            .iter()
            .map(|t| (&t.playlist, t.extents.len(), t.size_bytes))
            .collect::<Vec<_>>()
    );
    // Refusing the composition is not refusing the disc.
    assert!(
        titles.iter().any(|t| t.playlist == "FEATURE_1.EVO"),
        "the part that DID resolve is still offered standalone"
    );
    assert!(titles.iter().any(|t| t.playlist == "TRAILER.EVO"));

    // ...and it is accounted, with its own cause, naming the clip.
    let line = events
        .iter()
        .find(|e| e.target == "titles" && e.field("clip") == Some("\"FEATURE_2.EVO\""))
        .unwrap_or_else(|| panic!("the dropped clip must be logged; got {events:?}"));
    assert_eq!(line.level, tracing::Level::WARN);
    assert_eq!(
        line.field("cause"),
        Some("no usable extent"),
        "the condition's OWN cause, not a neighbouring one: {line:?}"
    );
}

// A file whose only dropped extent is a non-empty one at abs LBA 0 must not compose
// a short clip: the scan wiring (`|| truncated`) has to refuse it, with its own cause.
#[test]
fn scan_hddvd_does_not_compose_a_feature_over_a_part_with_a_dropped_lba0_extent() {
    let vti = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO", "TRAILER.EVO"]);
    let files = vec![
        file("FEATURE_1.EVO", 100, 5000, 10 * 2048, false),
        file("FEATURE_2.EVO", 101, 8000, 14 * 2048, false),
        file("TRAILER.EVO", 102, 12000, 2 * 2048, false),
        file_with("HVA00001.VTI", 103, 15000, vti, false),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let mut disc = volume(&root);
    // Two short ADs: 10 sectors at rel LBA 0, then 4 at 8000.
    let mut icb = build_file_icb(14 * 2048, 0, false);
    icb[212..216].copy_from_slice(&16u32.to_le_bytes());
    icb[216..220].copy_from_slice(&(10u32 * 2048).to_le_bytes());
    icb[224..228].copy_from_slice(&(4u32 * 2048).to_le_bytes());
    icb[228..232].copy_from_slice(&8000u32.to_le_bytes());
    disc.put_bytes(PART_START + 101, &icb);
    let mut udf = udf::read_filesystem(&mut disc).expect("fs");
    // Data LBAs become absolute, so rel LBA 0 is abs LBA 0.
    udf.set_partition_start(0);

    let (titles, events) =
        crate::testlog::capture(|| scan_hddvd_titles(&mut disc, &udf).expect("scan"));

    assert!(
        !titles.iter().any(|t| t.playlist == "FEATURE"),
        "a part with a dropped lba-0 extent must not be composed short; got {:?}",
        titles
            .iter()
            .map(|t| (&t.playlist, t.size_bytes))
            .collect::<Vec<_>>()
    );
    assert!(titles.iter().any(|t| t.playlist == "FEATURE_1.EVO"));
    let line = events
        .iter()
        .find(|e| e.target == "titles" && e.field("clip") == Some("\"FEATURE_2.EVO\""))
        .unwrap_or_else(|| panic!("the dropped clip must be logged; got {events:?}"));
    assert_eq!(line.field("cause"), Some("no usable extent"), "{line:?}");
}

// An .evo whose ICB declares an UNRECORDED (ECMA-167 4/14.14.1.1 type-1)
// extent must yield NO title: those sectors hold undefined data, so
// neither splicing them in nor skipping them is a real rip.
#[test]
fn scan_hddvd_titles_refuses_a_clip_with_an_unrecorded_extent() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(&mut disc, &[("FEATURE.EVO", 1, 5000)]);

    // Control: unpatched, this fixture really does produce a title — so a
    // later empty result means the hole was rejected, not that the
    // fixture was inert.
    assert_eq!(
        scan_hddvd_titles(&mut disc, &udf).expect("scan").len(),
        1,
        "fixture must yield a title before the hole is introduced"
    );

    // Rewrite FEATURE.EVO's ICB (laid at PART_START + 100) with a
    // two-descriptor short-AD list: an unrecorded 2048-byte extent at LBA
    // 4999, then the real 4096-byte content at 5000.
    let mut icb = build_file_icb(4096, 5000, false);
    icb[212..216].copy_from_slice(&16u32.to_le_bytes()); // l_ad: two short ADs
    icb[216..220].copy_from_slice(&0x4000_0800u32.to_le_bytes()); // type 1, 2048 bytes
    icb[220..224].copy_from_slice(&4999u32.to_le_bytes());
    icb[224..228].copy_from_slice(&4096u32.to_le_bytes()); // type 0, 4096 bytes
    icb[228..232].copy_from_slice(&5000u32.to_le_bytes());
    disc.put_bytes(PART_START + 100, &icb);

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert!(
        titles.is_empty(),
        "a clip with an unrecorded extent has no truthful read plan; got \
             extents {:?}",
        titles.iter().map(|t| &t.extents).collect::<Vec<_>>()
    );
}

#[test]
fn parse_timecode_hhmmssff_at_60fps() {
    // 01:37:20:00 = 5840 nominal seconds, x1.001 at the NTSC tick rate.
    assert!((parse_timecode("01:37:20:00", 60).unwrap() - 5840.0 * 1.001).abs() < 1e-6);
    // 00:48:29:50 = 48m29s + 50/60 frames.
    let want = (48.0 * 60.0 + 29.0 + 50.0 / 60.0) * 1.001;
    assert!((parse_timecode("00:48:29:50", 60).unwrap() - want).abs() < 1e-6);
    // MM:SS:FF short form (hours omitted).
    let want = (125.0 + 15.0 / 60.0) * 1.001;
    assert!((parse_timecode("02:05:15", 60).unwrap() - want).abs() < 1e-6);
    assert_eq!(parse_timecode("garbage", 60), None);
    assert_eq!(parse_timecode("", 60), None);
}

// A real HD DVD (VPLST000.XPL, timeBase="60fps") against its own EVOs as measured
// by ffprobe: title time runs at 60000/1001, so 60 exact reads every title 0.1% short.
#[test]
fn xpl_60fps_timecodes_run_at_ntsc_rate() {
    for (tc, evo_secs) in [
        ("00:49:08:40", 2951.604), // PEVOB_2 (feature clip 2) video start
        ("00:14:49:00", 889.888),  // hazards
        ("00:04:42:00", 282.272),  // daisy
        ("00:02:01:56", 122.064),  // intro
    ] {
        let got = parse_timecode(tc, 60).unwrap();
        assert!(
            (got - evo_secs).abs() < 0.1,
            "{tc}: {got} vs EVO {evo_secs}"
        );
    }
    // PAL tick base is exact.
    assert!((parse_timecode("00:14:49:00", 50).unwrap() - 889.0).abs() < 1e-9);
}

// Timecode frames count in timeBase, not tickBase (the markup tick clock).
#[test]
fn xpl_timecodes_use_time_base_not_tick_base() {
    let xpl = |attrs: &str| {
        format!(
            r#"<Playlist xmlns="http://www.dvdforum.org/2005/HDDVDVideo/Playlist">
  <TitleSet {attrs}>
    <Title titleNumber="1" titleDuration="00:00:10:30">
      <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:10:30" src="file:///dvddisc/HVDVD_TS/A.MAP"/>
    </Title>
  </TitleSet>
</Playlist>"#
        )
    };
    let dur = |attrs: &str| parse_xpl_titles(xpl(attrs).as_bytes())[0].duration_secs;
    let ntsc60 = 10.5 * 1.001;
    let d = dur(r#"timeBase="60fps" tickBase="24fps""#);
    assert!(
        (d - ntsc60).abs() < 1e-9,
        "timeBase 60 wins over tickBase 24: {d}"
    );
    let d = dur(r#"tickBase="60fps""#);
    assert!((d - ntsc60).abs() < 1e-9, "tickBase is the fallback: {d}");
    let d = dur(r#"timeBase="50fps" tickBase="60fps""#);
    assert!((d - 10.6).abs() < 1e-9, "50fps unadjusted: {d}");
    let d = dur("");
    assert!((d - ntsc60).abs() < 1e-9, "default 60fps: {d}");
}

#[test]
fn evo_from_src_maps_map_sidecar_to_evo() {
    assert_eq!(
        evo_from_src("file:///dvddisc/HVDVD_TS/FEATURE_1.MAP").as_deref(),
        Some("feature_1.evo")
    );
    // Already an EVO, or lowercase feature — normalise to lower `.evo`.
    assert_eq!(evo_from_src("feature.EVO").as_deref(), Some("feature.evo"));
    assert_eq!(
        evo_from_src("file:///x/feature_Divide.MAP").as_deref(),
        Some("feature_divide.evo")
    );
    // Empty stem → None (defensive against a malformed src).
    assert_eq!(evo_from_src("file:///x/").as_deref(), None);
}

#[test]
fn parse_xpl_titles_reads_titles_clips_chapters_durations() {
    let titles = parse_xpl_titles(SYNTH_XPL.as_bytes());
    assert_eq!(titles.len(), 2, "MainMovie + one deleted-scene title");

    let mm = &titles[0];
    assert_eq!(mm.number, 2);
    assert_eq!(mm.name, "Main Movie");
    assert!(
        (mm.duration_secs - 5840.0 * 1.001).abs() < 1e-6,
        "97:20 from titleDuration"
    );
    // The layer-break split is ONE title with TWO clips, contiguous timeline.
    assert_eq!(mm.clips.len(), 2);
    assert_eq!(mm.clips[0].evo, "feature_1.evo");
    assert_eq!(mm.clips[1].evo, "feature_2.evo");
    assert!(
        (mm.clips[0].end_secs - mm.clips[1].begin_secs).abs() < 1e-6,
        "FEATURE_2 begins exactly where FEATURE_1 ends (seamless join)"
    );
    assert!(
        mm.clips[1].begin_secs > 0.0,
        "second clip carries a title-time offset"
    );
    assert_eq!(mm.chapters.len(), 2);
    assert!((mm.chapters[1] - (3.0 * 60.0 + 40.0 + 30.0 / 60.0) * 1.001).abs() < 1e-6);

    let del = &titles[1];
    assert_eq!(del.name, "Deleted Scenes - Veronica Past");
    assert_eq!(del.clips.len(), 1);
    assert_eq!(del.clips[0].evo, "del5_veronicapast.evo");
}

// `[HD]` §4.4.2 Table 4-13 (Encapsulation Format for Hash): "AACS", type 12h, reserved,
// Nfs at bytes 7..11, the 272-byte Resource File Name field, the data, a Hash Pointer.
fn arf(kind: u8, data: &[u8]) -> Vec<u8> {
    let mut v = b"AACS".to_vec();
    v.extend_from_slice(&[kind, 0, 0]);
    v.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let mut name = b"VPLST000.XPL.AACS".to_vec();
    name.resize(272, 0);
    v.extend_from_slice(&name);
    v.extend_from_slice(data);
    v.extend_from_slice(&1u32.to_be_bytes());
    v
}

#[test]
fn parse_xpl_titles_reads_a_playlist_wrapped_as_an_aacs_arf() {
    let bare = parse_xpl_titles(SYNTH_XPL.as_bytes());
    assert!(!bare.is_empty());
    for kind in [0x12, 0x02, 0x21] {
        let wrapped = parse_xpl_titles(&arf(kind, SYNTH_XPL.as_bytes()));
        assert_eq!(wrapped.len(), bare.len(), "type {kind:#04x}");
        assert_eq!(wrapped[0].duration_secs, bare[0].duration_secs);
    }
    // Encrypted ARFs (01h, 11h) cannot be read without the Title Key.
    assert!(parse_xpl_titles(&arf(0x11, SYNTH_XPL.as_bytes())).is_empty());
}

#[test]
fn parse_xpl_titles_returns_empty_on_non_xml() {
    assert!(parse_xpl_titles(b"not xml at all").is_empty());
    assert!(parse_xpl_titles(&[0xFF, 0x00, 0x01, 0x02]).is_empty());
    assert!(parse_xpl_titles(b"<Playlist></Playlist>").is_empty());
}

// A playlist declaring far more titles than any real disc must be capped at MAX_XPL_TITLES
// before probe_evo_streams runs per title (drive-time amplification).
#[test]
fn parse_xpl_titles_caps_a_playlist_declaring_absurdly_many_titles() {
    const DECLARED: usize = MAX_XPL_TITLES + 500;
    let mut xpl = String::with_capacity(DECLARED * 56 + 128);
    xpl.push_str(r#"<?xml version="1.0" encoding="utf-8"?><Playlist><TitleSet>"#);
    for _ in 0..DECLARED {
        xpl.push_str(r#"<Title><PrimaryAudioVideoClip src="A.EVO"/></Title>"#);
    }
    xpl.push_str("</TitleSet></Playlist>");

    let titles = parse_xpl_titles(xpl.as_bytes());
    assert_eq!(
        titles.len(),
        MAX_XPL_TITLES,
        "a playlist declaring {DECLARED} titles must be capped at \
             {MAX_XPL_TITLES}; each surviving title costs a real probe_evo_streams \
             pass over the medium"
    );
}

/// The control: a realistic playlist keeps every title it declares.
#[test]
fn parse_xpl_titles_keeps_every_title_of_a_realistic_playlist() {
    let titles = parse_xpl_titles(SYNTH_XPL.as_bytes());
    assert!(
        !titles.is_empty() && titles.len() < MAX_XPL_TITLES,
        "the synthetic real-world playlist must survive the cap untouched, \
             got {} titles",
        titles.len()
    );
}

// Builds a playlist nesting `nesting` <Title> elements with `clips`/
// `chapters` elements at the innermost level — since parse_xpl_titles
// collects via descendants(), every ancestor sees the same clip list.
fn nested_title_xpl(nesting: usize, clips: usize, chapters: usize) -> String {
    let mut xpl = String::with_capacity(nesting * 16 + clips * 40 + chapters * 40 + 128);
    xpl.push_str(r#"<?xml version="1.0" encoding="utf-8"?><Playlist><TitleSet>"#);
    for _ in 0..nesting {
        xpl.push_str("<Title>");
    }
    for _ in 0..clips {
        xpl.push_str(
            r#"<PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:01:00" src="A.EVO"/>"#,
        );
    }
    for _ in 0..chapters {
        xpl.push_str(r#"<Chapter titleTimeBegin="00:00:01:00"/>"#);
    }
    for _ in 0..nesting {
        xpl.push_str("</Title>");
    }
    xpl.push_str("</TitleSet></Playlist>");
    xpl
}

// CLIPS PER TITLE: neither the title cap nor the depth cap bounds how many clip elements
// ONE title collects, and descendants() means nested ancestors multiply the count.
#[test]
fn parse_xpl_titles_caps_clips_per_title_against_descendant_amplification() {
    const NESTING: usize = 25;
    const CLIPS: usize = MAX_XPL_CLIPS_PER_TITLE + 500;

    let xpl = nested_title_xpl(NESTING, CLIPS, 0);
    let titles = parse_xpl_titles(xpl.as_bytes());

    // The nesting itself must survive the depth guard, or this test would
    // pass for the wrong reason (an empty fallback).
    assert_eq!(
        titles.len(),
        NESTING,
        "all {NESTING} nested <Title> elements must parse, so the \
             amplification is really being exercised"
    );

    let total: usize = titles.iter().map(|t| t.clips.len()).sum();
    for t in &titles {
        assert!(
            t.clips.len() <= MAX_XPL_CLIPS_PER_TITLE,
            "a title collected {} clips, above the {MAX_XPL_CLIPS_PER_TITLE} \
                 cap; total across titles {total} (a 64 MiB XPL scales this to \
                 tens of millions)",
            t.clips.len()
        );
    }
    assert!(
        total <= NESTING * MAX_XPL_CLIPS_PER_TITLE,
        "aggregate clip count {total} must be bounded by titles x cap"
    );
}

// CHAPTERS PER TITLE: the same descendants() amplification, on the second unbounded
// collect() in the same loop, bounded separately from clips.
#[test]
fn parse_xpl_titles_caps_chapters_per_title() {
    const NESTING: usize = 25;
    const CHAPTERS: usize = MAX_XPL_CHAPTERS_PER_TITLE + 500;

    // One clip, so the title is kept (`clips.is_empty()` skips otherwise).
    let xpl = nested_title_xpl(NESTING, 1, CHAPTERS);
    let titles = parse_xpl_titles(xpl.as_bytes());
    assert_eq!(titles.len(), NESTING);

    for t in &titles {
        assert!(
            t.chapters.len() <= MAX_XPL_CHAPTERS_PER_TITLE,
            "a title collected {} chapters, above the \
                 {MAX_XPL_CHAPTERS_PER_TITLE} cap",
            t.chapters.len()
        );
    }
}

// The control: a realistic multi-clip title still resolves EVERY clip and chapter (losing
// either to the cap would cost a genuine disc half its feature).
#[test]
fn parse_xpl_titles_keeps_every_clip_of_a_realistic_title() {
    let titles = parse_xpl_titles(SYNTH_XPL.as_bytes());
    assert_eq!(titles.len(), 2);
    assert_eq!(
        titles[0].clips.len(),
        2,
        "the layer-break split must keep BOTH clips through the cap"
    );
    assert_eq!(titles[0].clips[0].evo, "feature_1.evo");
    assert_eq!(titles[0].clips[1].evo, "feature_2.evo");
    assert_eq!(
        titles[0].chapters.len(),
        2,
        "both chapters must survive the chapter cap"
    );
    assert_eq!(titles[1].clips.len(), 1);
}

#[test]
fn parse_xpl_titles_refuses_deeply_nested_playlist() {
    const DEPTH: usize = 50_000;
    let mut xpl = String::with_capacity(DEPTH * 8 + 64);
    xpl.push_str(r#"<?xml version="1.0" encoding="utf-8"?>"#);
    for _ in 0..DEPTH {
        xpl.push_str("<n>");
    }
    for _ in 0..DEPTH {
        xpl.push_str("</n>");
    }
    assert!(
        parse_xpl_titles(xpl.as_bytes()).is_empty(),
        "a hostile nesting depth must fall back, not abort the process"
    );
}

// The depth guard must not reject real discs: adds self-closing tags, a comment, and a
// processing instruction the pre-parse scanner must not miscount as nesting.
#[test]
fn parse_xpl_titles_accepts_real_world_nesting_depth() {
    let titles = parse_xpl_titles(SYNTH_XPL.as_bytes());
    assert_eq!(titles.len(), 2, "a real playlist still parses");
    assert_eq!(titles[0].clips.len(), 2);

    // Comments and processing instructions carry `<` and `/>` that a naive
    // scanner would miscount as element nesting.
    let decl = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
    let fake = "<a>".repeat(MAX_XPL_DEPTH + 10);
    let tricky = SYNTH_XPL.replacen(
        decl,
        &format!("{decl}\n<!-- {fake} -->\n<?authoring {fake} ?>"),
        1,
    );
    assert_eq!(parse_xpl_titles(tricky.as_bytes()).len(), 2);
}

// More than MAX_XPL_DEPTH fake open tags inside a comment / PI must not count as nesting.
#[test]
fn xpl_depth_ignores_open_tags_inside_comments_and_pis() {
    let fake = "<a>".repeat(MAX_XPL_DEPTH + 10);
    assert!(xpl_within_limits(&format!("<r><!-- {fake} --></r>")));
    assert!(xpl_within_limits(&format!("<r><?pi {fake} ?></r>")));
    // Control: the same tags as real elements are over the limit.
    assert!(!xpl_within_limits(&format!("<r>{fake}</r>")));
}

// The authoritative path: when VPLST000.XPL is present, titles come from
// the playlist — layer-break split composed into ONE title with real
// duration/name/chapters/offsets, not the clip-name heuristic.
#[test]
fn scan_hddvd_composes_titles_from_xpl_playlist() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_xpl(
        &mut disc,
        &[
            ("FEATURE_1.EVO", 2000, 5000),
            ("FEATURE_2.EVO", 1800, 9000),
            ("DEL5_VERONICAPAST.EVO", 100, 12000),
        ],
        SYNTH_XPL.as_bytes(),
    );
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(
        titles.len(),
        2,
        "the two playlist titles that resolve to clips"
    );

    let mm = titles
        .iter()
        .find(|t| t.playlist == "Main Movie")
        .expect("MainMovie composed from the playlist");
    assert_eq!(mm.playlist_id, 2);
    assert!(
        (mm.duration_secs - 5840.0 * 1.001).abs() < 1.0,
        "97:20 duration from titleDuration, not 0/unknown"
    );
    assert_eq!(
        mm.clips.len(),
        2,
        "layer-break split kept as ONE title, two clips"
    );
    // FEATURE_2's clip carries the 48:29 offset (45 kHz ticks) — the datum
    // that splices it onto FEATURE_1's timeline instead of restarting at 0.
    assert!(
        mm.clips[1].in_time > 100_000_000,
        "FEATURE_2 offset onto the title timeline (48:29 * 45000), got {}",
        mm.clips[1].in_time
    );
    assert_eq!(mm.chapters.len(), 2);
    assert_eq!(mm.chapters[0].name, "1", "bare ordinal chapter name");
    assert_eq!(mm.chapters[0].time_secs, 0.0);
    assert!((mm.chapters[1].time_secs - 220.5 * 1.001).abs() < 1e-6);
    // Both feature halves are in ONE title's extents.
    assert!(!mm.extents.is_empty());
}

// An XPL whose titles all name absent clips composes to nothing; the scan must fall
// back to the per-clip heuristic instead of listing zero titles.
#[test]
fn scan_hddvd_falls_back_when_xpl_composes_to_nothing() {
    let mut disc = MemDisc::new();
    let xpl = r#"<?xml version="1.0"?><Playlist><TitleSet><Title>
            <PrimaryAudioVideoClip src="GONE.EVO"/></Title></TitleSet></Playlist>"#;
    let udf = make_hddvd_fs_xpl(&mut disc, &[("REAL.EVO", 100, 5000)], xpl.as_bytes());
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 1, "heuristic fallback lists the real clip");
    assert_eq!(titles[0].playlist, "REAL.EVO");
}

// ── parse_vti_clip_order: bound / cap / termination edge cases ────────

// MAX_VTI_HITS must be exact, not off-by-one. All entries here are
// stride-aligned, so the cap is directly visible as the output length.
#[test]
fn parse_vti_clip_order_caps_hits_at_exact_boundary_same_residue() {
    let table_start = 0x200usize;
    let n = MAX_VTI_HITS + 50;
    let mut v = vec![0u8; table_start + n * VTI_CLIP_ENTRY_STRIDE];
    v[..HDDVD_VTI_MAGIC.len()].copy_from_slice(HDDVD_VTI_MAGIC);
    for i in 0..n {
        let off = table_start + i * VTI_CLIP_ENTRY_STRIDE + 0x42;
        v[off..off + b"X.EVO".len()].copy_from_slice(b"X.EVO");
    }
    let out = parse_vti_clip_order(&v);
    assert_eq!(
        out.len(),
        MAX_VTI_HITS,
        "the scan must stop at exactly MAX_VTI_HITS, not one past it"
    );
}

// A name-byte run reaching the exact end of the buffer with no NUL
// terminator must not read out of bounds.
#[test]
fn parse_vti_clip_order_handles_unterminated_name_run_at_buffer_end() {
    let mut v = HDDVD_VTI_MAGIC.to_vec();
    v.extend_from_slice(b"\0TRAILER.EVO"); // a name with no NUL after it, ending at EOF
    let out = parse_vti_clip_order(&v);
    assert!(
        out.is_empty(),
        "unterminated trailing run yields no entries (and must not panic)"
    );
}

// A .EVO-suffixed name run followed by an in-bounds byte that is NOT a
// NUL must not be treated as terminated.
#[test]
fn parse_vti_clip_order_requires_actual_nul_terminator_not_just_in_bounds() {
    let mut v = HDDVD_VTI_MAGIC.to_vec();
    v.extend_from_slice(b"FEATURE.EVO");
    v.push(0x01); // in-bounds terminator byte, but NOT a NUL
    v.extend_from_slice(&[0u8; 16]);
    let out = parse_vti_clip_order(&v);
    assert!(
        out.is_empty(),
        "a non-NUL byte after .EVO must not count as terminated"
    );
}

// A NUL-terminated run not ending in ".EVO" must never be collected:
// NUL-termination and the .EVO-suffix check are independent gates.
#[test]
fn parse_vti_clip_order_rejects_nul_terminated_names_without_evo_suffix() {
    let mut v = HDDVD_VTI_MAGIC.to_vec();
    for _ in 0..20 {
        v.extend_from_slice(b"HELLO\0"); // nul-terminated, 5 bytes, not .EVO
    }
    let out = parse_vti_clip_order(&v);
    assert!(
        out.is_empty(),
        "non-.EVO nul-terminated names must not be collected"
    );
}

// A short (<4-byte) NUL-terminated name must be rejected by the length
// guard BEFORE the .EVO-suffix slice runs (else name.len() - 4 underflows).
#[test]
fn parse_vti_clip_order_short_circuits_length_check_before_slicing_short_names() {
    let mut v = HDDVD_VTI_MAGIC.to_vec();
    v.push(b' '); // non-name-byte separator: isolates "AB" from the magic run
    v.extend_from_slice(b"AB\0"); // 2-byte name, under the 4-byte slice width
    let out = parse_vti_clip_order(&v);
    assert!(
        out.is_empty(),
        "short name is rejected without slicing/panicking"
    );
}

#[test]
fn usable_extents_flags_a_dropped_lba0_data_extent() {
    let (exts, truncated) = usable_extents(&[(0, 10), (500, 4)]);
    assert_eq!(exts.len(), 1);
    assert!(truncated, "lba-0 data extent dropped => truncated plan");
    let (_, truncated) = usable_extents(&[(0, 0), (500, 4)]);
    assert!(!truncated, "empty extent is harmless");
}

#[test]
fn compose_xpl_titles_drops_a_title_naming_an_absent_clip() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [(
        "a.evo".to_string(),
        ("A.EVO".to_string(), 1000u64, vec![parts::extent(1, 1)]),
    )]
    .into_iter()
    .collect();
    let clip = |evo: &str, b: f64, e: f64| XplClip {
        evo: evo.to_string(),
        begin_secs: b,
        end_secs: e,
        clip_begin_secs: None,
    };
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 20.0,
        clips: vec![clip("a.evo", 0.0, 10.0), clip("gone.evo", 10.0, 20.0)],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert!(
        titles.is_empty(),
        "title with an absent clip must be dropped"
    );
}

// A disc with `ADV_OBJ/VPLST000.XPL` of `len` spaces.
fn xpl_disc(len: usize) -> (MemDisc, udf::UdfFs) {
    let root = dir(
        "",
        10,
        vec![],
        vec![dir(
            "ADV_OBJ",
            30,
            vec![file_with("VPLST000.XPL", 40, 4000, vec![b' '; len], true)],
            vec![],
        )],
    );
    mount(&root)
}

#[test]
fn read_xpl_capped_rejects_an_oversized_playlist() {
    let (mut disc, udf) = xpl_disc(MAX_XPL_BYTES + 1);
    let r = read_xpl_capped(&mut disc, &udf, "/ADV_OBJ/VPLST000.XPL");
    assert!(matches!(r, Ok(None)));
    let (r, events) =
        crate::testlog::capture(|| read_adv_obj_xpl(&mut disc, &udf).expect("no halt"));
    assert!(r.is_none());
    let line = events
        .iter()
        .find(|e| e.target == "titles" && e.field("xpl") == Some("\"VPLST000.XPL\""))
        .unwrap_or_else(|| panic!("oversized playlist must be logged; got {events:?}"));
    assert_eq!(line.level, tracing::Level::WARN);
    assert!(
        line.message().contains("exceeds the parser cap"),
        "{line:?}"
    );
}

#[test]
fn read_xpl_capped_accepts_a_playlist_of_exactly_the_cap() {
    let (mut disc, udf) = xpl_disc(MAX_XPL_BYTES);
    let r = read_xpl_capped(&mut disc, &udf, "/ADV_OBJ/VPLST000.XPL").expect("read");
    assert_eq!(r.map(|b| b.len()), Some(MAX_XPL_BYTES));
}

#[test]
fn read_adv_obj_xpl_logs_an_unreadable_playlist_and_reads_as_absent() {
    let (disc, udf) = xpl_disc(100);
    let mut bad = FaultyDisc::new(disc, &[PART_START + 4000], Fault::Sector, 0);
    let (r, events) =
        crate::testlog::capture(|| read_adv_obj_xpl(&mut bad, &udf).expect("no halt"));
    assert!(r.is_none());
    let line = events
        .iter()
        .find(|e| e.field("xpl") == Some("\"VPLST000.XPL\""))
        .unwrap_or_else(|| panic!("unreadable playlist must be logged; got {events:?}"));
    assert_eq!(line.field("error"), Some("read failed: Sector"), "{line:?}");
}

#[test]
fn read_adv_obj_xpl_propagates_halted() {
    let (disc, udf) = xpl_disc(100);
    let mut halted = FaultyDisc::new(disc, &[PART_START + 4000], Fault::Ended, 0);
    let r = read_adv_obj_xpl(&mut halted, &udf);
    assert!(matches!(&r, Err(e) if e.ends(&halted)), "{r:?}");
}

// A Stop while resolving a clip's extents ends the scan; it is not "clip unreadable".
#[test]
fn scan_hddvd_titles_surfaces_a_stop_resolving_extents() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(&mut disc, &[("FEATURE.EVO", 1, 5000)]);
    // FEATURE.EVO's ICB.
    let mut reader = FaultyDisc::new(disc, &[PART_START + 100], Fault::Ended, 0);
    let res = scan_hddvd_titles(&mut reader, &udf);
    assert!(matches!(&res, Err(e) if e.ends(&reader)), "{res:?}");
}

// A title whose end precedes its begin never reports a negative duration.
#[test]
fn compose_xpl_titles_clamps_a_reversed_clip_duration_and_names_by_number() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [(
        "a.evo".to_string(),
        ("A.EVO".to_string(), 1000u64, vec![parts::extent(1, 1)]),
    )]
    .into_iter()
    .collect();
    let xpl_titles = vec![XplTitle {
        number: 7,
        name: String::new(),
        duration_secs: 10.0,
        clips: vec![XplClip {
            evo: "a.evo".to_string(),
            begin_secs: 9.0,
            end_secs: 5.0,
            clip_begin_secs: None,
        }],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert_eq!(titles[0].clips[0].duration_secs, 0.0);
    assert_eq!(
        titles[0].playlist, "TITLE_7",
        "an unnamed title is named by number"
    );
}

// A title with no displayName is named by its id attribute.
#[test]
fn parse_xpl_titles_falls_back_to_the_id_attribute_for_the_name() {
    let xpl = r#"<Playlist><TitleSet timeBase="60fps">
            <Title titleNumber="3" titleDuration="00:00:10:00" id="Bonus3">
              <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:10:00" src="file:///x/B.MAP"/>
            </Title></TitleSet></Playlist>"#;
    let titles = parse_xpl_titles(xpl.as_bytes());
    assert_eq!(titles[0].name, "Bonus3");
}

// ── read_adv_obj_xpl: prefix AND suffix are both required ──────────────

/// A file matching the `vplst` prefix but NOT the `.xpl` suffix must not
/// be adopted as the playlist — both conditions are independently
/// required, one must not be short-circuited away by the other.
#[test]
fn read_adv_obj_xpl_requires_both_vplst_prefix_and_xpl_suffix() {
    let root = dir(
        "",
        10,
        vec![],
        vec![dir(
            "ADV_OBJ",
            30,
            vec![file_with(
                "VPLST_NOTES.TXT",
                40,
                4000,
                b"not a playlist".to_vec(),
                true,
            )],
            vec![],
        )],
    );
    let (mut disc, udf) = mount(&root);
    assert!(
        read_adv_obj_xpl(&mut disc, &udf).expect("read").is_none(),
        "prefix match alone (not ending .xpl) must not select a file"
    );
}

// An XPL title naming a clip with no truthful read plan must be dropped
// whole (not composed short): `unusable` distinguishes "doesn't exist"
// from "exists but can't be ripped truthfully".
#[test]
fn compose_xpl_titles_drops_a_title_naming_an_unusable_clip() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [(
        "a.evo".to_string(),
        ("A.EVO".to_string(), 1000u64, vec![parts::extent(1, 1)]),
    )]
    .into_iter()
    .collect();
    // b.evo exists on the disc but carries an unrecorded extent.
    let unusable: std::collections::HashSet<String> = ["b.evo".to_string()].into_iter().collect();
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 20.0,
        clips: vec![
            XplClip {
                evo: "a.evo".to_string(),
                begin_secs: 0.0,
                end_secs: 10.0,
                clip_begin_secs: None,
            },
            XplClip {
                evo: "b.evo".to_string(),
                begin_secs: 10.0,
                end_secs: 20.0,
                clip_begin_secs: None,
            },
        ],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(&xpl_titles, &clip_extents, &unusable);
    assert!(
        titles.is_empty(),
        "half of this title's runtime cannot be read, so composing it \
             would ship a short title as a complete one; got {:?}",
        titles
            .iter()
            .map(|t| (t.clips.len(), t.size_bytes))
            .collect::<Vec<_>>()
    );
}

// ── compose_xpl_titles: size/offset arithmetic ─────────────────────────

// Clip sizes are SUMMED (not multiplied), in/out ticks are
// seconds * 45000 (not divided), duration_secs is end - begin.
#[test]
fn compose_xpl_titles_sums_sizes_and_computes_in_out_times() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [
        (
            "a.evo".to_string(),
            ("A.EVO".to_string(), 1000u64, vec![parts::extent(1, 1)]),
        ),
        (
            "b.evo".to_string(),
            ("B.EVO".to_string(), 2000u64, vec![parts::extent(2, 1)]),
        ),
    ]
    .into_iter()
    .collect();
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 10.0,
        clips: vec![
            XplClip {
                evo: "a.evo".to_string(),
                begin_secs: 2.0,
                end_secs: 5.0,
                clip_begin_secs: Some(100.0),
            },
            XplClip {
                evo: "b.evo".to_string(),
                begin_secs: 5.0,
                end_secs: 9.0,
                clip_begin_secs: Some(0.0),
            },
        ],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert_eq!(titles.len(), 1);
    let t = &titles[0];
    assert_eq!(t.size_bytes, 3000, "clip sizes summed, not multiplied");
    assert!(
        t.clips.iter().all(|c| !c.marks_on_pes_clock),
        "HD DVD XPL clip times are not on the PES clock"
    );
    assert_eq!(
        t.clips[0].in_time,
        (2.0f64 * 45000.0) as u32,
        "in_time is begin_secs * 45000, not divided"
    );
    assert_eq!(
        t.clips[0].out_time,
        (5.0f64 * 45000.0) as u32,
        "out_time is end_secs * 45000, not divided"
    );
    assert!(
        (t.clips[0].duration_secs - 3.0).abs() < 1e-9,
        "duration_secs is end_secs - begin_secs, not +/÷: got {}",
        t.clips[0].duration_secs
    );
    assert!(
        (t.clips[1].duration_secs - 4.0).abs() < 1e-9,
        "second clip's duration is also end - begin: got {}",
        t.clips[1].duration_secs
    );
    let segments: Vec<_> = (t.selection_evidence.segments.iter())
        .map(|s| (s.unit.as_str(), s.start, s.end))
        .collect();
    assert_eq!(
        segments,
        [("A", 4_500_000, 4_635_000), ("B", 0, 180_000)],
        "segments use the clip's own range, not the title timeline"
    );
}

// Without clipTimeBegin the clip's own range is unknown: no segments, not timeline guesses.
#[test]
fn compose_xpl_titles_leaves_segments_empty_without_clip_time_begin() {
    let clip_extents: std::collections::BTreeMap<String, (String, u64, Vec<Extent>)> = [(
        "a.evo".to_string(),
        ("A.EVO".to_string(), 1000u64, vec![parts::extent(1, 1)]),
    )]
    .into_iter()
    .collect();
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 10.0,
        clips: vec![XplClip {
            evo: "a.evo".to_string(),
            begin_secs: 2.0,
            end_secs: 5.0,
            clip_begin_secs: None,
        }],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert_eq!(titles.len(), 1);
    assert!(titles[0].selection_evidence.segments.is_empty());
}

#[test]
fn parse_xpl_titles_reads_clip_time_begin() {
    let xpl = r#"<Playlist><TitleSet timeBase="60fps">
            <Title titleNumber="1" titleDuration="00:00:10:00">
              <PrimaryAudioVideoClip titleTimeBegin="00:00:05:00" titleTimeEnd="00:00:10:00" clipTimeBegin="00:01:00:00" src="file:///x/A.MAP"/>
              <PrimaryAudioVideoClip titleTimeBegin="00:00:10:00" titleTimeEnd="00:00:12:00" src="file:///x/B.MAP"/>
            </Title></TitleSet></Playlist>"#;
    let titles = parse_xpl_titles(xpl.as_bytes());
    assert!((titles[0].clips[0].clip_begin_secs.unwrap_or(-1.0) - 60.0 * 1.001).abs() < 1e-6);
    assert_eq!(titles[0].clips[1].clip_begin_secs, None);
}

// size_bytes sums DISC-DECLARED clip sizes, uncross-checked against real extents, so two
// clips near u64::MAX must saturate, not panic/wrap.
#[test]
fn compose_xpl_titles_saturates_absurd_disc_declared_clip_sizes() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [
        (
            "a.evo".to_string(),
            ("A.EVO".to_string(), u64::MAX, vec![parts::extent(1, 1)]),
        ),
        (
            "b.evo".to_string(),
            ("B.EVO".to_string(), u64::MAX, vec![parts::extent(2, 1)]),
        ),
    ]
    .into_iter()
    .collect();
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 10.0,
        clips: vec![
            XplClip {
                evo: "a.evo".to_string(),
                begin_secs: 0.0,
                end_secs: 5.0,
                clip_begin_secs: None,
            },
            XplClip {
                evo: "b.evo".to_string(),
                begin_secs: 5.0,
                end_secs: 10.0,
                clip_begin_secs: None,
            },
        ],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert_eq!(titles.len(), 1);
    assert_eq!(
        titles[0].size_bytes,
        u64::MAX,
        "the sum must saturate at u64::MAX, never wrap to a small number"
    );
}

// A crafted playlist can name the SAME.evo many times over; each repeat must NOT push
// another copy of its extents onto the title (dedup keyed on.evo, mirroring bluray.rs's
// seen_clips gate).
#[test]
fn compose_xpl_titles_dedups_repeated_clip_references_by_evo() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [(
        "a.evo".to_string(),
        (
            "A.EVO".to_string(),
            1000u64,
            vec![
                parts::extent(1, 1),
                parts::extent(2, 1),
                parts::extent(3, 1),
            ],
        ),
    )]
    .into_iter()
    .collect();

    const REPEATS: usize = 5000;
    let clips: Vec<XplClip> = (0..REPEATS)
        .map(|i| XplClip {
            evo: "a.evo".to_string(),
            begin_secs: i as f64,
            end_secs: i as f64 + 1.0,
            clip_begin_secs: None,
        })
        .collect();
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: REPEATS as f64,
        clips,
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert_eq!(titles.len(), 1);
    assert_eq!(
        titles[0].extents.len(),
        3,
        "the same .evo named {REPEATS} times must contribute its 3 extents \
             ONCE, not {REPEATS} times over — got {} extents",
        titles[0].extents.len()
    );
}

// Control for the de-dup above: several DISTINCT clips must all still
// resolve — the key must not accidentally collapse different clips.
#[test]
fn compose_xpl_titles_resolves_all_distinct_clips_despite_dedup() {
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = [
        (
            "a.evo".to_string(),
            ("A.EVO".to_string(), 1000u64, vec![parts::extent(1, 1)]),
        ),
        (
            "b.evo".to_string(),
            ("B.EVO".to_string(), 2000u64, vec![parts::extent(2, 1)]),
        ),
        (
            "c.evo".to_string(),
            ("C.EVO".to_string(), 3000u64, vec![parts::extent(3, 1)]),
        ),
    ]
    .into_iter()
    .collect();
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 30.0,
        clips: vec![
            XplClip {
                evo: "a.evo".to_string(),
                begin_secs: 0.0,
                end_secs: 5.0,
                clip_begin_secs: None,
            },
            XplClip {
                evo: "b.evo".to_string(),
                begin_secs: 5.0,
                end_secs: 15.0,
                clip_begin_secs: None,
            },
            XplClip {
                evo: "c.evo".to_string(),
                begin_secs: 15.0,
                end_secs: 30.0,
                clip_begin_secs: None,
            },
        ],
        chapters: vec![],
        complete: true,
    }];
    let titles = compose_xpl_titles(
        &xpl_titles,
        &clip_extents,
        &std::collections::HashSet::new(),
    );
    assert_eq!(titles.len(), 1);
    assert_eq!(
        titles[0].extents.len(),
        3,
        "three DISTINCT clips must all resolve — one extent each, not \
             collapsed by an over-eager de-dup key"
    );
    assert_eq!(
        titles[0].size_bytes, 6000,
        "all three distinct sizes summed"
    );
}

// scan_hddvd_titles VTI selection: a file with the real ADVANCED-VTS
// magic but the wrong extension must never be adopted as the nav file —
// falls back to one title per clip, not a same-content impostor by magic.
#[test]
fn scan_hddvd_titles_ignores_a_vti_look_alike_with_the_wrong_extension() {
    let vti_bytes = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    let files = vec![
        file_with("IMPOSTER.DAT", 90, 20000, vti_bytes, true),
        file("FEATURE_1.EVO", 100, 5000, 10 * 2048, true),
        file("FEATURE_2.EVO", 101, 8000, 6 * 2048, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let (mut disc, udf) = mount(&root);

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(
        titles.len(),
        2,
        "no real .vti present -> no VTI-driven composition, one title per clip"
    );
}

// A clip whose extents cannot be resolved must drop the SPLIT FEATURE (not compose it from
// the remaining part as if whole).
#[test]
fn scan_hddvd_titles_drops_a_split_feature_whose_part_cannot_be_read() {
    // The VTI clip table is the ONLY source of authored order, and the
    // composed feature title exists only for clips it names. Without it
    // this test cannot distinguish the fix from its absence.
    let vti_bytes = synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]);
    let files = vec![
        file_with("HVA00001.VTI", 90, 20000, vti_bytes, true),
        file("FEATURE_1.EVO", 100, 5000, 4 * 2048, true),
        file("FEATURE_2.EVO", 101, 9000, 4 * 2048, true),
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let mut disc = volume(&root);
    // Blank FEATURE_2's ICB: descriptor tag becomes 0 (neither 261 nor
    // 266), what the parser sees when an ICB sector can't be read back
    // intact. Deliberately not an unrecorded extent — that's covered elsewhere.
    disc.put_bytes(PART_START + 101, &[0u8; 2048]);
    let udf = udf::read_filesystem(&mut disc).expect("fs");
    assert!(
        matches!(
            udf.file_extents(&mut disc, "/HVDVD_TS/FEATURE_2.EVO"),
            Err(udf::Error::Damaged { .. })
        ),
        "fixture must fail as damaged, not as unrecorded"
    );
    // Guard the guard: if the VTI ever stopped parsing, `order` would be
    // empty and the assertion below would hold for the wrong reason.
    assert_eq!(
        parse_vti_clip_order(&synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"])),
        vec!["FEATURE_1.EVO".to_string(), "FEATURE_2.EVO".to_string()],
        "fixture VTI must yield both feature parts in authored order"
    );

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    // FEATURE_1 alone must not be offered as the feature. It may still
    // appear as its own standalone clip title — that stands alone and is
    // honest — but nothing may present it as the composed whole.
    let composed: Vec<_> = titles
        .iter()
        .filter(|t| t.clips.len() > 1 || t.playlist.eq_ignore_ascii_case("FEATURE"))
        .map(|t| &t.playlist)
        .collect();
    assert!(
        composed.is_empty(),
        "a split feature missing one part must not compose; got {composed:?}"
    );
}

// A zero-byte clip (ICB AD data_len == 0, the UDF AD-list terminator) must not produce a
// title. Exercises the upstream file_extents terminator path, not the scan's own
// zero-sector guard.
#[test]
fn scan_hddvd_titles_excludes_a_clip_with_zero_sectors() {
    let files = vec![
        file("REAL.EVO", 100, 5000, 4 * 2048, true), // ordinary, valid clip
        file("BOGUS.EVO", 101, 9000, 0, true),       // size 0 -> zero-sector extent
    ];
    let root = dir("", 10, vec![], vec![dir("HVDVD_TS", 20, files, vec![])]);
    let (mut disc, udf) = mount(&root);

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(
        titles.len(),
        1,
        "the zero-sector clip must not produce a title"
    );
    assert_eq!(titles[0].playlist, "REAL.EVO");
}

// Memoization alone is NOT the whole fix: distinct extent lists (each a 1-sector File
// Entry) all miss the memo, so MAX_HDDVD_CLIPS is what bounds that.
#[test]
fn scan_hddvd_titles_caps_a_directory_declaring_absurdly_many_clips() {
    const ENTRIES: usize = MAX_HDDVD_CLIPS + 300;

    let mut disc = MemDisc::new();
    // Each entry gets its OWN File Entry and its OWN data extent, so no two
    // resolve to the same extent list and the memo never hits.
    let specs: Vec<_> = (0..ENTRIES)
        .map(|i| {
            // ICBs live far past the directory's own FID data (~230 KB
            // from LBA 21) so laying the FIDs cannot clobber them.
            file(
                &format!("C{i:05}.EVO"),
                100_000 + i as u32,
                1_000_000 + i as u32 * 8,
                2048,
                true,
            )
        })
        .collect();
    lay_hddvd_clips(&mut disc, specs);
    let udf = udf::read_filesystem(&mut disc).expect("fs");

    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(
        titles.len(),
        MAX_HDDVD_CLIPS,
        "a directory declaring {ENTRIES} clips must be capped at \
             {MAX_HDDVD_CLIPS}; each surviving clip costs a real \
             probe_evo_streams pass over the medium"
    );
}

/// The control for the cap: a realistic disc keeps every clip it carries.
#[test]
fn scan_hddvd_titles_keeps_every_clip_of_a_realistic_disc() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(
        &mut disc,
        &[
            ("FEATURE_1.EVO", 2000, 5000),
            ("FEATURE_2.EVO", 1800, 9000),
            ("TRAILER.EVO", 300, 12000),
            ("DELOGO.EVO", 40, 13000),
        ],
    );
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(
        titles.len(),
        4,
        "a real disc's clips must survive the cap untouched"
    );
}

// ── Exact content segments need the whole clip list ──

fn two_clip_extents() -> BTreeMap<String, (String, u64, Vec<Extent>)> {
    [("a.evo", "A.EVO", 1), ("b.evo", "B.EVO", 2)]
        .into_iter()
        .map(|(key, name, lba)| {
            let extent = parts::extent(lba, 1);
            (key.to_string(), (name.to_string(), 1000u64, vec![extent]))
        })
        .collect()
}

fn xpl_clip(evo: &str, begin_secs: f64, clip_begin_secs: Option<f64>) -> XplClip {
    XplClip {
        evo: evo.to_string(),
        begin_secs,
        end_secs: begin_secs + 3.0,
        clip_begin_secs,
    }
}

fn composed_segments(clips: Vec<XplClip>, complete: bool) -> Vec<ContentSegment> {
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 10.0,
        clips,
        chapters: vec![],
        complete,
    }];
    let set = std::collections::HashSet::new();
    let titles = compose_xpl_titles(&xpl_titles, &two_clip_extents(), &set);
    assert_eq!(titles.len(), 1);
    titles[0].selection_evidence.segments.clone()
}

// One clip without clipTimeBegin leaves the whole title undescribed, not just that clip.
#[test]
fn compose_xpl_titles_leaves_segments_empty_when_one_clip_lacks_clip_time_begin() {
    let both = vec![
        xpl_clip("a.evo", 0.0, Some(0.0)),
        xpl_clip("b.evo", 3.0, Some(0.0)),
    ];
    assert_eq!(composed_segments(both, true).len(), 2);
    let partial = vec![
        xpl_clip("a.evo", 0.0, Some(0.0)),
        xpl_clip("b.evo", 3.0, None),
    ];
    assert!(composed_segments(partial, true).is_empty());
}

#[test]
fn compose_xpl_titles_leaves_segments_empty_for_an_incomplete_clip_list() {
    let both = vec![
        xpl_clip("a.evo", 0.0, Some(0.0)),
        xpl_clip("b.evo", 3.0, Some(0.0)),
    ];
    assert!(composed_segments(both, false).is_empty());
}

#[test]
fn parse_xpl_titles_marks_a_title_cut_at_the_clip_cap() {
    let at_cap = parse_xpl_titles(nested_title_xpl(1, MAX_XPL_CLIPS_PER_TITLE, 0).as_bytes());
    assert!(at_cap[0].complete);
    let past = parse_xpl_titles(nested_title_xpl(1, MAX_XPL_CLIPS_PER_TITLE + 1, 0).as_bytes());
    assert_eq!(past[0].clips.len(), MAX_XPL_CLIPS_PER_TITLE);
    assert!(!past[0].complete);
}

#[test]
fn parse_xpl_titles_marks_a_title_with_a_clip_naming_no_evo() {
    let xpl = r#"<Playlist><TitleSet timeBase="60fps">
            <Title titleNumber="1" titleDuration="00:00:10:00">
              <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:05:00" clipTimeBegin="00:00:00:00" src="file:///x/A.MAP"/>
              <PrimaryAudioVideoClip titleTimeBegin="00:00:05:00" titleTimeEnd="00:00:10:00" clipTimeBegin="00:00:00:00" src="file:///x/"/>
            </Title>
            <Title titleNumber="2" titleDuration="00:00:05:00">
              <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:05:00" clipTimeBegin="00:00:00:00" src="file:///x/A.MAP"/>
            </Title></TitleSet></Playlist>"#;
    let titles = parse_xpl_titles(xpl.as_bytes());
    assert_eq!(titles[0].clips.len(), 1);
    assert!(!titles[0].complete);
    assert!(titles[1].complete);
}

/// Round-3 LOW: a clip whose titleTimeBegin or titleTimeEnd is missing or unparseable
/// has no exact length, so its title is incomplete (no segments).
#[test]
fn parse_xpl_titles_marks_a_title_with_a_clip_lacking_title_times() {
    let clip = |times: &str| {
        format!(
            r#"<Playlist><TitleSet timeBase="60fps"><Title titleNumber="1" titleDuration="00:00:10:00">
              <PrimaryAudioVideoClip {times} clipTimeBegin="00:00:00:00" src="file:///x/A.MAP"/>
            </Title></TitleSet></Playlist>"#
        )
    };
    let whole = r#"titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:05:00""#;
    assert!(parse_xpl_titles(clip(whole).as_bytes())[0].complete);
    for times in [
        r#"titleTimeBegin="00:00:00:00""#,
        r#"titleTimeEnd="00:00:05:00""#,
        r#"titleTimeBegin="00:00:xx:00" titleTimeEnd="00:00:05:00""#,
        r#"titleTimeBegin="00:00:00:00" titleTimeEnd="bad""#,
        // Round-4 LOW: an end at or before the begin is garbled too.
        r#"titleTimeBegin="00:10:00:00" titleTimeEnd="00:05:00:00""#,
        r#"titleTimeBegin="00:00:05:00" titleTimeEnd="00:00:05:00""#,
    ] {
        let titles = parse_xpl_titles(clip(times).as_bytes());
        assert_eq!(titles[0].clips.len(), 1, "{times}");
        assert!(!titles[0].complete, "{times}");
    }
}

#[test]
fn xpl_depth_counts_elements_behind_a_comment_that_opens_with_gt() {
    let block = format!(
        "{}<!-->{}-->",
        "<a>".repeat(MAX_XPL_DEPTH),
        "</a>".repeat(MAX_XPL_DEPTH)
    );
    assert!(!xpl_within_limits(&block.repeat(2)));
}

#[test]
fn a_playlist_title_naming_an_absent_clip_is_logged() {
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 10.0,
        clips: vec![xpl_clip("gone.evo", 0.0, None)],
        chapters: vec![],
        complete: true,
    }];
    let set = std::collections::HashSet::new();
    let (titles, events) =
        crate::testlog::capture(|| compose_xpl_titles(&xpl_titles, &two_clip_extents(), &set));
    assert!(titles.is_empty());
    assert!(
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.field("clip") == Some("\"gone.evo\"")),
        "{events:?}"
    );
}

#[test]
fn an_unparsed_playlist_is_logged() {
    for xpl in ["<a><b></a>".to_string(), "<n>".repeat(MAX_XPL_DEPTH + 1)] {
        let (titles, events) = crate::testlog::capture(|| parse_xpl_titles(xpl.as_bytes()));
        assert!(titles.is_empty());
        let warns = events.iter().filter(|e| e.level == tracing::Level::WARN);
        assert_eq!(warns.count(), 1, "{events:?}");
    }
}

#[test]
fn an_xpl_title_name_loses_its_control_characters() {
    let xpl = r#"<Playlist><TitleSet><Title titleNumber="1" displayName="A&#x9B;2J">
        <PrimaryAudioVideoClip src="a.evo"/></Title></TitleSet></Playlist>"#;
    assert_eq!(parse_xpl_titles(xpl.as_bytes())[0].name, "A2J");
}

#[test]
fn the_highest_numbered_playlist_is_used() {
    let files = ["VPLST090.XPL", "VPLST100.XPL", "VPLST.XPL"]
        .iter()
        .enumerate()
        .map(|(i, n)| file_with(n, 40 + i as u32, 4000 + i as u32 * 10, b"x".to_vec(), true))
        .collect();
    let root = dir("", 10, vec![], vec![dir("ADV_OBJ", 30, files, vec![])]);
    let (_, udf) = mount(&root);
    assert_eq!(playlist_name(&udf), Some("VPLST100.XPL"));
}

// `HVDVD_TS/` holding `evos` (name, sectors, data LBA) and a VTI listing `order`.
fn make_hddvd_fs_vti(disc: &mut MemDisc, order: &[&str], evos: &[(&str, u32, u32)]) -> udf::UdfFs {
    let mut files: Vec<_> = evos
        .iter()
        .enumerate()
        .map(|(i, (name, sectors, data_lba))| {
            let size = u64::from(*sectors) * 2048;
            file(name, 100 + i as u32, *data_lba, size, true)
        })
        .collect();
    files.push(file_with(
        "HVA00001.VTI",
        90,
        4000,
        synthetic_vti(order),
        true,
    ));
    lay_hddvd_clips(disc, files);
    udf::read_filesystem(disc).expect("fs")
}

#[test]
fn a_feature_part_missing_from_the_disc_is_not_composed_around() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_vti(
        &mut disc,
        &["FEATURE_1.EVO", "FEATURE_2.EVO"],
        &[("FEATURE_1.EVO", 200, 5000)],
    );
    let (titles, events) =
        crate::testlog::capture(|| scan_hddvd_titles(&mut disc, &udf).expect("scan"));
    assert!(titles.iter().all(|t| t.playlist != "FEATURE"));
    assert!(titles.iter().any(|t| t.playlist == "FEATURE_1.EVO"));
    assert!(
        events.iter().any(
            |e| e.level == tracing::Level::WARN && e.field("clip") == Some("\"feature_2.evo\"")
        ),
        "{events:?}"
    );
}

#[test]
fn a_feature_part_named_twice_is_used_once() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_vti(
        &mut disc,
        &["FEATURE_1.EVO", "FEATURE_1.EVO"],
        &[("FEATURE_1.EVO", 200, 5000)],
    );
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    let feature = titles.iter().find(|t| t.playlist == "FEATURE");
    let feature = feature.expect("composed feature");
    assert_eq!(feature.extents.len(), 1);
    assert_eq!(feature.size_bytes, 200 * 2048);
}

#[test]
fn composed_titles_hold_a_bounded_number_of_extents() {
    let extents: Vec<Extent> = (0..1000).map(|i| parts::extent(i + 1, 1)).collect();
    let clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = BTreeMap::from([(
        "a.evo".to_string(),
        ("A.EVO".to_string(), 1000u64 * 2048, extents),
    )]);
    let xpl_titles: Vec<XplTitle> = (0..10)
        .map(|number| XplTitle {
            number,
            name: String::new(),
            duration_secs: 3.0,
            clips: vec![xpl_clip("a.evo", 0.0, None)],
            chapters: vec![],
            complete: true,
        })
        .collect();
    let set = std::collections::HashSet::new();
    let titles = compose_xpl_titles(&xpl_titles, &clip_extents, &set);
    let held: usize = titles.iter().map(|t| t.extents.len()).sum();
    assert!(!titles.is_empty());
    assert!(held <= 4096, "{held}");
}

// A two-part feature authored second part first: FEATURE_1 at 5000, FEATURE_2 at 8000.
const REVERSED: [&str; 2] = ["FEATURE_2.EVO", "FEATURE_1.EVO"];
const PARTS: [(&str, u32, u32); 2] = [("FEATURE_1.EVO", 200, 5000), ("FEATURE_2.EVO", 200, 8000)];

#[test]
fn the_feature_follows_the_authored_order() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_vti(&mut disc, &REVERSED, &PARTS);
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    let feature = titles.iter().find(|t| t.playlist == "FEATURE");
    let feature = feature.expect("composed feature");
    assert_eq!(feature.extents[0].start_lba, PART_START + 8000);
}

#[test]
fn every_title_has_its_own_playlist_id() {
    let mut disc = MemDisc::new();
    let mut evos = PARTS.to_vec();
    evos.extend([("TRAILER.EVO", 100, 11000), ("DELOGO.EVO", 100, 12000)]);
    let udf = make_hddvd_fs_vti(&mut disc, &REVERSED, &evos);
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 3);
    let ids: std::collections::HashSet<_> = titles.iter().map(|t| t.playlist_id).collect();
    assert_eq!(ids.len(), titles.len());
}

#[test]
fn composed_extents_follow_playback_order() {
    let xpl_titles = vec![XplTitle {
        number: 1,
        name: "T".to_string(),
        duration_secs: 6.0,
        clips: vec![xpl_clip("b.evo", 0.0, None), xpl_clip("a.evo", 3.0, None)],
        chapters: vec![],
        complete: true,
    }];
    let set = std::collections::HashSet::new();
    let titles = compose_xpl_titles(&xpl_titles, &two_clip_extents(), &set);
    let starts: Vec<u32> = titles[0].extents.iter().map(|e| e.start_lba).collect();
    assert_eq!(starts, [2, 1]);
}

#[test]
fn xpl_depth_reads_quoted_attribute_values() {
    assert!(!xpl_within_limits(
        &"<n a=\"/>\">".repeat(MAX_XPL_DEPTH + 10)
    ));
}

#[test]
fn an_arf_claiming_more_data_than_it_has_is_cut() {
    let mut v = arf(0x12, b"<x/>");
    v[7..11].copy_from_slice(&u32::MAX.to_be_bytes());
    assert_eq!(arf_resource(&v).unwrap().len(), v.len() - ARF_HEADER_LEN);
}

#[test]
fn a_stray_name_before_the_table_does_not_win() {
    let mut vti = synthetic_vti(&["A.EVO", "B.EVO"]);
    vti[0x100..0x10A].copy_from_slice(b"STRAY.EVO\0");
    assert_eq!(parse_vti_clip_order(&vti), ["A.EVO", "B.EVO"]);
}

// The clip cap drops surplus clips, not the VTI listed after them.
#[test]
fn a_vti_listed_after_surplus_clips_is_still_read() {
    let clip = |name: &str, i: u32| file(name, 100_000 + i, 1_000_000 + i * 8, 2048, true);
    let mut files = vec![clip("FEATURE_1.EVO", 0), clip("FEATURE_2.EVO", 1)];
    files.extend((0..MAX_HDDVD_CLIPS).map(|i| clip(&format!("C{i:05}.EVO"), 2)));
    files.push(file_with(
        "HVA00001.VTI",
        90,
        4000,
        synthetic_vti(&["FEATURE_1.EVO", "FEATURE_2.EVO"]),
        true,
    ));
    let mut disc = MemDisc::new();
    lay_hddvd_clips(&mut disc, files);
    let udf = udf::read_filesystem(&mut disc).expect("fs");
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert!(titles.iter().any(|t| t.playlist == "FEATURE"));
}

#[test]
fn a_utf16_playlist_reads_as_its_utf8_twin() {
    type Unit = fn(u16) -> [u8; 2];
    let orders: [([u8; 2], Unit); 2] = [
        ([0xFF, 0xFE], u16::to_le_bytes),
        ([0xFE, 0xFF], u16::to_be_bytes),
    ];
    for (bom, unit) in orders {
        let mut xpl = bom.to_vec();
        xpl.extend(SYNTH_XPL.encode_utf16().flat_map(unit));
        let titles = parse_xpl_titles(&xpl);
        assert_eq!(titles.len(), 2, "{bom:?}");
        assert_eq!(titles[0].name, "Main Movie");
        assert_eq!(titles[0].number, 2);
    }
}

#[test]
fn a_clip_naming_no_evo_is_logged() {
    let xpl = r#"<Playlist><TitleSet timeBase="60fps">
            <Title titleNumber="1" titleDuration="00:00:10:00">
              <PrimaryAudioVideoClip titleTimeBegin="00:00:00:00" titleTimeEnd="00:00:05:00" clipTimeBegin="00:00:00:00" src="file:///x/A.MAP"/>
              <PrimaryAudioVideoClip titleTimeBegin="00:00:05:00" titleTimeEnd="00:00:10:00" clipTimeBegin="00:00:00:00" src="file:///x/"/>
            </Title></TitleSet></Playlist>"#;
    let (_, events) = crate::testlog::capture(|| parse_xpl_titles(xpl.as_bytes()));
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.field("nameless").is_some())
        .collect();
    assert_eq!(warns.len(), 1, "{events:?}");
    assert_eq!(warns[0].field("nameless"), Some("1"));
    assert_eq!(warns[0].field("title"), Some("1"));
}

#[test]
fn clips_past_the_cap_are_logged() {
    const ENTRIES: usize = MAX_HDDVD_CLIPS + 1;
    let mut disc = MemDisc::new();
    let specs: Vec<_> = (0..ENTRIES)
        .map(|i| {
            file(
                &format!("C{i:05}.EVO"),
                100_000 + i as u32,
                1_000_000 + i as u32 * 8,
                2048,
                true,
            )
        })
        .collect();
    lay_hddvd_clips(&mut disc, specs);
    let udf = udf::read_filesystem(&mut disc).expect("fs");
    let (_, events) = crate::testlog::capture(|| scan_hddvd_titles(&mut disc, &udf).expect("scan"));
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.field("surplus").is_some())
        .collect();
    assert_eq!(warns.len(), 1);
    assert_eq!(warns[0].field("surplus"), Some("1"));
}

#[test]
fn a_clip_name_listed_twice_is_one_title() {
    let mut disc = MemDisc::new();
    lay_hddvd_clips(
        &mut disc,
        vec![
            file("A.EVO", 100, 5_000, 2048, true),
            file("A.EVO", 101, 6_000, 2048, true),
        ],
    );
    let udf = udf::read_filesystem(&mut disc).expect("fs");
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 1);
}

#[test]
fn a_featurette_is_not_part_of_the_feature() {
    assert!(!is_feature_clip("FEATURETTE.EVO"));
    assert!(!is_feature_clip("featurette_1.evo"));
}

#[test]
fn a_featurette_keeps_its_own_title() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_vti(
        &mut disc,
        &["FEATURE_1.EVO", "FEATURE_2.EVO", "FEATURETTE.EVO"],
        &[
            ("FEATURE_1.EVO", 100, 5000),
            ("FEATURE_2.EVO", 100, 6000),
            ("FEATURETTE.EVO", 100, 7000),
        ],
    );
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    let feature = titles.iter().find(|t| t.playlist == "FEATURE");
    assert_eq!(feature.expect("composed feature").extents.len(), 2);
    assert!(
        titles
            .iter()
            .any(|t| t.extents.len() == 1 && t.extents[0].start_lba == PART_START + 7000)
    );
}

#[test]
fn a_vti_without_a_clip_table_is_logged() {
    let mut disc = MemDisc::new();
    lay_hddvd_clips(
        &mut disc,
        vec![
            file("A.EVO", 100, 5_000, 2048, true),
            file_with("HVA00001.VTI", 90, 4000, vec![0; 2048], true),
        ],
    );
    let udf = udf::read_filesystem(&mut disc).expect("fs");
    let (_, events) = crate::testlog::capture(|| scan_hddvd_titles(&mut disc, &udf).expect("scan"));
    assert!(
        events
            .iter()
            .any(|e| e.field("vti") == Some("\"HVA00001.VTI\"")
                && e.message().contains("no clip table")),
        "{events:?}"
    );
}

#[test]
fn a_playlist_with_too_many_namespaces_is_refused() {
    let one_tag: String = (0..300).map(|i| format!(" xmlns:n{i}=\"b\"")).collect();
    assert!(!xpl_within_limits(&format!("<r{one_tag}/>")));
    let siblings = "<a xmlns:n=\"b\"/>".repeat(300);
    assert!(!xpl_within_limits(&format!("<r>{siblings}</r>")));
}

#[test]
fn a_playlist_with_too_many_attributes_is_refused() {
    let attrs: String = (0..300).map(|i| format!(" a{i}=\"\"")).collect();
    assert!(!xpl_within_limits(&format!("<r{attrs}/>")));
}

#[test]
fn equals_signs_in_a_value_are_no_attributes() {
    let value = "=".repeat(300);
    assert!(xpl_within_limits(&format!("<r a=\"{value}\"/>")));
    assert!(xpl_within_limits(SYNTH_XPL));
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
    let udf = udf::read_filesystem(&mut src).expect("fs");
    let titles = scan_hddvd_titles(&mut src, &udf).expect("scan");
    let feature = titles.iter().find(|t| t.playlist == "FEATURE_1.EVO");
    assert_eq!(feature.expect("the feature").size_bytes, 300 * 2048);
}
