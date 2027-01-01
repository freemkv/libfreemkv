use super::*;
use crate::udf::fixture::{DirSpec, FileSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
use std::io::{Cursor, Write as _};

// ── scan_locator_ids ────────────────────────────────────────────────────
#[test]
fn scan_finds_mpls_filenames() {
    let mut ids = HashSet::new();
    scan_locator_ids("bd://JAR:00000/00800.mpls", &mut ids);
    assert!(ids.contains(&800));
    let mut ids = HashSet::new();
    scan_locator_ids("00243.MPLS", &mut ids);
    assert!(ids.contains(&243));
}

#[test]
fn scan_finds_playlist_locator_constants() {
    let mut ids = HashSet::new();
    scan_locator_ids("bd://0.PLAYLIST:00800", &mut ids);
    assert!(ids.contains(&800));
}

#[test]
fn scan_ignores_bare_integers() {
    // An integer-only string carries no ".mpls"/"PLAYLIST:" locator, so it
    // must NOT become a candidate — bare integers defer to the failsafe.
    let mut ids = HashSet::new();
    scan_locator_ids("800", &mut ids);
    scan_locator_ids("theNumberIs 00800 done", &mut ids);
    assert!(ids.is_empty());
}

// ── choose_dominant ─────────────────────────────────────────────────────
#[test]
fn dominant_single_multi_audio_candidate_wins() {
    assert_eq!(choose_dominant(&[(800, 7000, 6)]), Some(800));
}

#[test]
fn dominant_requires_multiple_audio() {
    // A lone candidate with a single audio stream is not a feature.
    assert_eq!(choose_dominant(&[(800, 7000, 1)]), None);
}

#[test]
fn dominant_needs_1_5x_over_runner_up() {
    // 7000 vs 5000 = 1.4x → ambiguous → None.
    assert_eq!(choose_dominant(&[(800, 7000, 6), (801, 5000, 6)]), None);
    // 7000 vs 4000 = 1.75x → dominant.
    assert_eq!(
        choose_dominant(&[(800, 7000, 6), (801, 4000, 6)]),
        Some(800)
    );
    // Exactly DOMINANCE_RATIO (1.5x) still counts as dominant.
    assert_eq!(
        choose_dominant(&[(800, 6000, 6), (801, 4000, 6)]),
        Some(800)
    );
}

#[test]
fn dominant_two_equal_durations_is_none() {
    assert_eq!(choose_dominant(&[(800, 7000, 6), (801, 7000, 6)]), None);
}

// ── props_hint ──────────────────────────────────────────────────────────
#[test]
fn props_hint_reads_feature_playlist_key() {
    let text = "menu.jar=00001\nfeature.playlist.id=00800\nfoo=bar\n";
    let h = props_hint(text, &|_| true).expect("hint");
    assert_eq!(h.playlist_id, Some(800));
    assert_eq!(h.filename.as_deref(), Some("00800.mpls"));
}

#[test]
fn props_hint_ignores_unrelated_keys() {
    assert!(props_hint("version=1\nbuild=42\n", &|_| true).is_none());
}

// Keys that merely mention "playlist"/"feature" (or contain "id" inside another
// word) are not a feature-playlist id; values must be a bare playlist number.
#[test]
fn props_hint_rejects_loose_keys_and_values() {
    for text in [
        "playlist.count=12",
        "playlistCount=12",
        "feature.video.width=1920",
        "trailer.playlist=00010",
        "menu_playlist=00005",
        "playlist.api.version=2",
        "playlist.version=v2.1",
        "feature.playlist=PL_2_v10",
        "feature.audio.id=2",
    ] {
        assert_eq!(props_hint(text, &|_| true), None, "{text}");
    }
}

#[test]
fn props_hint_accepts_feature_playlist_id_spellings() {
    for text in [
        "featurePlaylistId=00800",
        "feature_playlist=00800.mpls",
        "main.feature.playlist.id = \"00800\"",
        "feature.playlist=bd://0.PLAYLIST:00800",
        "title.feature=00800.mpls",
        "disc.feature.file=00800.mpls",
        "feature.playlist=bd://0.PLAYLIST:00800.MARK:00001",
    ] {
        let h = props_hint(text, &|_| true).unwrap_or_else(|| panic!("{text}"));
        assert_eq!(h.playlist_id, Some(800), "{text}");
    }
}

// A bare `feature.id` number is not a playlist; a line naming a playlist that
// is not on the disc gives way to a later one that is.
#[test]
fn props_hint_needs_a_playlist_and_skips_missing_ones() {
    assert_eq!(props_hint("main.feature.id=00800", &|_| true), None);
    // `file` alone may name a clip, not a playlist.
    assert_eq!(props_hint("disc.feature.file=00800", &|_| true), None);
    let text = "feature.playlist=00012\nmain.feature.playlist=00800\n";
    let h = props_hint(text, &|id| id == 800).expect("later real playlist");
    assert_eq!(h.playlist_id, Some(800));
}

// ── mpls fixture builder (compact single-play-item playlist) ─────────────
fn audio_stream_entry(pid: u16) -> Vec<u8> {
    let mut out = vec![3u8, 0x01]; // se_len, type = PlayItem clip
    out.extend_from_slice(&pid.to_be_bytes());
    // attrs: coding_type(TrueHD) + (5.1<<4|48k) + language
    let attrs = [0x83u8, (6 << 4) | 1, b'e', b'n', b'g'];
    out.push(attrs.len() as u8);
    out.extend_from_slice(&attrs);
    out
}

// A playlist: one play item of `secs` seconds with `n_audio` audio streams.
fn build_mpls(secs: u32, n_audio: u8) -> Vec<u8> {
    build_mpls_pg(secs, n_audio, 0)
}

// As `build_mpls`, plus `n_pg` PG subtitle streams after the audio.
fn build_mpls_pg(secs: u32, n_audio: u8, n_pg: u8) -> Vec<u8> {
    let playlist_start: u32 = 40;
    let mut buf = Vec::new();
    buf.extend_from_slice(b"MPLS0200");
    buf.extend_from_slice(&playlist_start.to_be_bytes());
    buf.extend_from_slice(&[0u8; 28]); // mark_start + pad to 40

    let pl_start = buf.len();
    buf.extend_from_slice(&[0u8; 4]); // length placeholder
    buf.extend_from_slice(&[0u8; 2]); // reserved
    buf.extend_from_slice(&1u16.to_be_bytes()); // num_play_items
    buf.extend_from_slice(&[0u8; 2]); // num_sub_paths

    let mut item = Vec::new();
    item.extend_from_slice(b"00000"); // clip_id
    item.extend_from_slice(b"M2TS");
    item.push(0); // reserved
    item.push(0); // is_multi_angle + connection_condition
    item.push(0); // stc_id
    item.extend_from_slice(&0u32.to_be_bytes()); // in_time
    item.extend_from_slice(&(secs * 45000).to_be_bytes()); // out_time
    item.extend_from_slice(&[0u8; 8]); // UO mask
    item.push(0); // misc
    item.push(0); // still_mode
    item.extend_from_slice(&[0u8; 2]); // still_time

    // STN table
    let stn_start = item.len();
    item.extend_from_slice(&[0u8; 2]); // length placeholder
    item.extend_from_slice(&[0u8; 2]); // reserved
    item.push(0); // n_video
    item.push(n_audio); // n_audio
    item.push(n_pg); // n_pg
    item.extend_from_slice(&[0u8; 5]); // ig/sec.../dv counts
    item.extend_from_slice(&[0u8; 4]); // reserved
    for i in 0..n_audio {
        item.extend_from_slice(&audio_stream_entry(0x1100 + i as u16));
    }
    for i in 0..n_pg {
        item.extend_from_slice(&[3, 0x01]);
        item.extend_from_slice(&(0x1200 + i as u16).to_be_bytes());
        item.extend_from_slice(&[4, 0x90, b'e', b'n', b'g']);
    }
    let stn_len = (item.len() - stn_start - 2) as u16;
    item[stn_start..stn_start + 2].copy_from_slice(&stn_len.to_be_bytes());

    buf.extend_from_slice(&(item.len() as u16).to_be_bytes());
    buf.extend_from_slice(&item);

    let pl_len = (buf.len() - pl_start - 4) as u32;
    buf[pl_start..pl_start + 4].copy_from_slice(&pl_len.to_be_bytes());
    buf
}

// Minimal `.class` carrying the given Utf8 constants (no fields/methods).
fn build_class(utf8: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&0xCAFEBABEu32.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes()); // minor
    out.extend_from_slice(&52u16.to_be_bytes()); // major
    out.extend_from_slice(&((utf8.len() + 1) as u16).to_be_bytes());
    for s in utf8 {
        out.push(1);
        out.extend_from_slice(&(s.len() as u16).to_be_bytes());
        out.extend_from_slice(s.as_bytes());
    }
    out.extend_from_slice(&[0u8; 14]); // access/this/super/interfaces/fields/methods/attrs (7 u16)
    out
}

// Zip entries into an in-memory jar (Stored).
fn build_jar(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for (name, data) in entries {
            w.start_file(*name, opts).unwrap();
            w.write_all(data).unwrap();
        }
        w.finish().unwrap();
    }
    buf
}

// Lay a BDMV tree with the given PLAYLIST + JAR (+ optional BDJO) files onto
// an in-memory disc and return (disc, udf). LBAs are hand-assigned and never
// overlap.
fn build_disc(
    playlists: Vec<(&str, Vec<u8>)>,
    jars: Vec<(&str, Vec<u8>)>,
    bdjos: Vec<(&str, Vec<u8>)>,
) -> (MemDisc, crate::udf::UdfFs) {
    build_disc_with(playlists, jars, bdjos, vec![])
}

// `build_disc` with the files `loose` in /BDMV/JAR/00000.
fn build_disc_with(
    playlists: Vec<(&str, Vec<u8>)>,
    jars: Vec<(&str, Vec<u8>)>,
    bdjos: Vec<(&str, Vec<u8>)>,
    loose: Vec<(&str, Vec<u8>)>,
) -> (MemDisc, crate::udf::UdfFs) {
    let mut icb = 100u32;
    let mut data = 2000u32;
    let mut next = |sz: u64| {
        let (i, d) = (icb, data);
        icb += 1;
        data += (sz / 2048) as u32 + 2;
        (i, d)
    };

    let mk = |files: Vec<(&str, Vec<u8>)>, next: &mut dyn FnMut(u64) -> (u32, u32)| {
        files
            .into_iter()
            .map(|(name, bytes)| {
                let (i, d) = next(bytes.len() as u64);
                file_with(name, i, d, bytes, true)
            })
            .collect::<Vec<FileSpec>>()
    };

    let playlist_dir = DirSpec {
        name: "PLAYLIST".to_string(),
        icb_lba: 50,
        dir_data_lba: 51,
        files: mk(playlists, &mut next),
        subdirs: vec![],
    };
    let mut folders = Vec::new();
    if !loose.is_empty() {
        folders.push(DirSpec {
            name: "00000".to_string(),
            icb_lba: 56,
            dir_data_lba: 57,
            files: mk(loose, &mut next),
            subdirs: vec![],
        });
    }
    let jar_dir = DirSpec {
        name: "JAR".to_string(),
        icb_lba: 52,
        dir_data_lba: 53,
        files: mk(jars, &mut next),
        subdirs: folders,
    };
    let mut subdirs = vec![playlist_dir, jar_dir];
    if !bdjos.is_empty() {
        subdirs.push(DirSpec {
            name: "BDJO".to_string(),
            icb_lba: 54,
            dir_data_lba: 55,
            files: mk(bdjos, &mut next),
            subdirs: vec![],
        });
    }
    let bdmv = DirSpec {
        name: "BDMV".to_string(),
        icb_lba: 12,
        dir_data_lba: 13,
        files: vec![],
        subdirs,
    };
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: vec![],
        subdirs: vec![bdmv],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    (disc, udf)
}

// ── Tier 1 integration ──────────────────────────────────────────────────
#[test]
fn tier1_resolves_from_embedded_playlists_xml() {
    let xml = br#"<playlists>
            <playlist name="Feature" id="00800" aud="eng,fra,spa" duration="7000" />
            <playlist name="Preview" id="00050" aud="eng" duration="120" />
        </playlists>"#;
    let jar = build_jar(&[
        ("com/studio/Menu.class", build_class(&["unrelated"])),
        ("00000/playlists.xml", xml.to_vec()),
    ]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 3))],
        vec![("00000.jar", jar)],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-1 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

#[test]
fn tier1_reads_a_latin1_manifest() {
    let xml = b"<playlists>
            <playlist name=\"Feature\" id=\"00800\" aud=\"eng,fra,spa\" duration=\"7000\" />
            <playlist name=\"Pr\xE9view\" id=\"00050\" aud=\"eng\" duration=\"120\" />
        </playlists>";
    let jar = build_jar(&[("00000/playlists.xml", xml.to_vec())]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 3))],
        vec![("00000.jar", jar)],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-1 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

// Fox picks the feature with the most streams (00800); the Paramount reading of the same
// text would pick the longest one (00900).
#[test]
fn an_embedded_dcx_xml_names_the_feature() {
    let xml = br#"<dcx><disc>
            <playlist id="00800" name="feature" durs="7000">
                <audio id="01" lang="eng"/><audio id="02" lang="fra"/>
            </playlist>
            <playlist id="00900" name="feature" durs="7100"><audio id="01" lang="eng"/></playlist>
        </disc></dcx>"#;
    let jar = build_jar(&[
        ("com/studio/Menu.class", build_class(&["unrelated"])),
        ("00000/dcx.xml", xml.to_vec()),
    ]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 3)),
            ("00900.mpls", build_mpls(7100, 3)),
        ],
        vec![("00000.jar", jar)],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-1 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

// ── Tier 2 integration ──────────────────────────────────────────────────
#[test]
fn tier2_resolves_dominant_mpls_locator() {
    // Autostart jar's class references "00800.mpls"; the disc has a long
    // 00800 (multi-audio) and a short 00801. No manifest → Tier-2 resolves.
    let class = build_class(&["bd://JAR:00000/00800.mpls", "some/other/String"]);
    let jar = build_jar(&[("com/studio/MainXlet.class", class)]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(120, 2)),
        ],
        vec![("00000.jar", jar)],
        vec![], // no BDJO → scan all jars
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(800));
    assert_eq!(hint.filename.as_deref(), Some("00800.mpls"));
}

#[test]
fn tier2_abstains_when_the_candidate_cap_truncates_the_harvest() {
    // 1100 distinct locators overrun MAX_CANDIDATES: the field is partial, so no hint.
    let strings: Vec<String> = (0..1100).map(|i| format!("{i:05}.mpls")).collect();
    let refs: Vec<&str> = strings.iter().map(String::as_str).collect();
    let jar = build_jar(&[("com/studio/MainXlet.class", build_class(&refs))]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(120, 2)),
        ],
        vec![("00000.jar", jar)],
        vec![],
    );
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

#[test]
fn tier2_abstains_when_candidate_not_a_real_playlist() {
    // The class points at 09999.mpls, which is not on the disc → no hit.
    let class = build_class(&["09999.mpls"]);
    let jar = build_jar(&[("com/studio/MainXlet.class", class)]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", jar)],
        vec![],
    );
    assert!(resolve(&mut disc, &udf, &[]).is_none());
}

#[test]
fn tier2_abstains_on_integer_only_bytecode() {
    // The autostart class carries only a bare integer constant (800) and no
    // .mpls / PLAYLIST: locator string — modern-Fox StandardMenuXlet shape.
    // No candidate is harvested → defer to the chapter failsafe.
    let mut class = Vec::new();
    class.extend_from_slice(&0xCAFEBABEu32.to_be_bytes());
    class.extend_from_slice(&0u16.to_be_bytes());
    class.extend_from_slice(&52u16.to_be_bytes());
    class.extend_from_slice(&2u16.to_be_bytes()); // cp_count = 2 (one entry)
    class.push(3); // CONSTANT_Integer
    class.extend_from_slice(&800u32.to_be_bytes());
    class.extend_from_slice(&[0u8; 14]);
    let jar = build_jar(&[("com/foxbd/StandardMenuXlet.class", class)]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", jar)],
        vec![],
    );
    assert!(resolve(&mut disc, &udf, &[]).is_none());
}

#[test]
fn tier2_uses_bdjo_autostart_jar_targeting() {
    // Two jars; only the autostart one (00000) names the feature. A decoy jar
    // (00009) points at a different real playlist. The BDJO AMT pins 00000 as
    // autostart, so only its candidate (00800) is harvested.
    let auto_class = build_class(&["00800.mpls"]);
    let decoy_class = build_class(&["00801.mpls"]);
    let auto_jar = build_jar(&[("com/studio/MainXlet.class", auto_class)]);
    let decoy_jar = build_jar(&[("com/studio/Decoy.class", decoy_class)]);

    let bdjo = bdjo_with_autostart("00000");
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            // 00801 is LONGER, so if the decoy jar were scanned it would win.
            ("00801.mpls", build_mpls(9000, 6)),
        ],
        vec![("00000.jar", auto_jar), ("00009.jar", decoy_jar)],
        vec![("00000.bdjo", bdjo)],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint via BDJO targeting");
    assert_eq!(
        hint.playlist_id,
        Some(800),
        "only the autostart jar's candidate should be considered"
    );
}

// A Tier-1 hint naming a playlist that is not on the disc is not evidence:
// the sweep continues and Tier 2 decides.
#[test]
fn tier1_hint_must_name_a_real_playlist() {
    let jar = build_jar(&[
        ("app.properties", b"feature.playlist.id=00012\n".to_vec()),
        ("com/studio/MainXlet.class", build_class(&["00800.mpls"])),
    ]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", jar)],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

// A candidate that cannot be read/parsed makes the field unknown: abstain
// rather than crown the lone readable survivor.
#[test]
fn tier2_abstains_when_a_candidate_cannot_be_scored() {
    let class = build_class(&["00800.mpls", "00801.mpls"]);
    let jar = build_jar(&[("com/studio/MainXlet.class", class)]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", b"not an mpls".to_vec()),
            ("00801.mpls", build_mpls(6500, 6)),
        ],
        vec![("00000.jar", jar)],
        vec![],
    );
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

// A candidate missing from the scan stats is re-read: a confirmed short playlist
// scores normally, an unreadable one (the scan may have failed on it) abstains.
#[test]
fn candidates_missing_from_scan_stats_are_confirmed_by_a_re_read() {
    let known = [PlaylistStat {
        id: 800,
        secs: 7000,
        audio: 6,
    }];
    for (other, want) in [(build_mpls(20, 2), Some(800)), (b"garbage".to_vec(), None)] {
        let class = build_class(&["00800.mpls", "00801.mpls"]);
        let jar = build_jar(&[("com/studio/MainXlet.class", class)]);
        let (mut disc, udf) = build_disc(
            vec![("00800.mpls", build_mpls(7000, 6)), ("00801.mpls", other)],
            vec![("00000.jar", jar)],
            vec![],
        );
        let got = resolve(&mut disc, &udf, &known).and_then(|h| h.playlist_id);
        assert_eq!(got, want);
    }
}

// More unscored candidates than the read budget is not a resolvable field.
#[test]
fn candidates_past_the_read_budget_abstain() {
    let names: Vec<String> = (0..=MAX_STAT_READS as u16)
        .map(|i| format!("{:05}.mpls", 100 + i))
        .collect();
    let mut refs: Vec<&str> = names.iter().map(String::as_str).collect();
    refs.push("00800.mpls");
    let jar = build_jar(&[("com/studio/MainXlet.class", build_class(&refs))]);
    let mut playlists = vec![("00800.mpls", build_mpls(7000, 6))];
    playlists.extend(names.iter().map(|n| (n.as_str(), build_mpls(20, 2))));
    let (mut disc, udf) = build_disc(playlists, vec![("00000.jar", jar)], vec![]);
    let known = [PlaylistStat {
        id: 800,
        secs: 7000,
        audio: 6,
    }];
    assert_eq!(resolve(&mut disc, &udf, &known), None);
}

// Stats for playlists the scan already parsed are reused, not re-read.
#[test]
fn tier2_uses_known_playlist_stats() {
    let class = build_class(&["00800.mpls"]);
    let jar = build_jar(&[("com/studio/MainXlet.class", class)]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", b"unreadable here".to_vec())],
        vec![("00000.jar", jar)],
        vec![],
    );
    let known = [PlaylistStat {
        id: 800,
        secs: 7000,
        audio: 6,
    }];
    let hint = resolve(&mut disc, &udf, &known).expect("hint from known stats");
    assert_eq!(hint.playlist_id, Some(800));
}

// An unreadable Tier-2 jar may hold the real feature's locator: abstain.
#[test]
fn tier2_abstains_when_a_target_jar_is_unreadable() {
    let jar = build_jar(&[("com/studio/MainXlet.class", build_class(&["00800.mpls"]))]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", b"not a zip".to_vec()), ("00001.jar", jar)],
        vec![],
    );
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

// One unreadable BDJO makes the autostart set partial: scan every jar instead,
// so the decoy jar's longer 00801 keeps the field ambiguous.
#[test]
fn unreadable_bdjo_widens_tier2_to_every_jar() {
    let auto_jar = build_jar(&[("com/studio/MainXlet.class", build_class(&["00800.mpls"]))]);
    let other_jar = build_jar(&[("com/studio/Other.class", build_class(&["00801.mpls"]))]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(9000, 6)),
        ],
        vec![("00000.jar", auto_jar), ("00009.jar", other_jar)],
        vec![
            ("00000.bdjo", bdjo_with_autostart("00000")),
            ("00001.bdjo", b"garbage".to_vec()),
        ],
    );
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

// Only AUTOSTART apps' jars are Tier-2 targets: a PRESENT-only decoy app's jar,
// naming a longer playlist, must not join the candidate set.
#[test]
fn tier2_ignores_non_autostart_apps() {
    let auto_jar = build_jar(&[("com/studio/MainXlet.class", build_class(&["00800.mpls"]))]);
    let decoy_jar = build_jar(&[("com/studio/Decoy.class", build_class(&["00801.mpls"]))]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(9000, 6)),
        ],
        vec![("00000.jar", auto_jar), ("00009.jar", decoy_jar)],
        vec![(
            "00000.bdjo",
            bdjo_with_apps(&[(1, "00000", ""), (2, "00009", "")]),
        )],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

// A manifest over MAX_MANIFEST_BYTES is skipped, so Tier 2 decides.
#[test]
fn oversized_manifest_is_not_a_tier1_hint() {
    let mut props = b"feature.playlist.id=00800\n".to_vec();
    props.resize(MAX_MANIFEST_BYTES + 16, b' ');
    let jar = build_jar(&[
        ("app.properties", props),
        ("com/studio/MainXlet.class", build_class(&["00801.mpls"])),
    ]);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(9000, 6)),
        ],
        vec![("00000.jar", jar)],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(801));
}

#[test]
fn props_hint_ignores_comment_lines() {
    for text in [
        "# feature.playlist.id=00800\n",
        "! feature.playlist.id=00800\n",
    ] {
        assert_eq!(props_hint(text, &|_| true), None, "{text}");
    }
}

// Only primary audio counts toward the multi-audio gate, not PG subtitles.
#[test]
fn mpls_stats_counts_only_audio_streams() {
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls_pg(7000, 1, 3))],
        vec![],
        vec![],
    );
    let files = crate::udf::FileIndex::of(udf.find_dir("/BDMV/PLAYLIST"));
    let mut budget = super::super::ReadBudget::new();
    let stats = mpls_stats(&mut disc, &udf, &files, &mut budget, 800);
    assert_eq!(stats, Some((7000, 1, false)));
}

// Only `NNNNN.mpls` names (five digits) are playlists.
#[test]
fn real_playlist_ids_requires_five_digit_stems() {
    let m = || build_mpls(60, 1);
    let (_disc, udf) = build_disc(
        vec![
            ("800.mpls", m()),
            ("0800a.mpls", m()),
            ("+0800.mpls", m()),
            ("00801.mpls", m()),
        ],
        vec![],
        vec![],
    );
    assert_eq!(real_playlist_ids(&udf), HashSet::from([801]));
}

// A sector source that records every LBA it is asked for.
struct Counting<'a>(&'a mut MemDisc, Vec<u32>);
impl SectorSource for Counting<'_> {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        self.1.extend(lba..lba + count as u32);
        self.0.read_sectors(lba, count, buf, recovery)
    }
}

// Both tiers share one pass over /BDMV/JAR: each jar is read from disc once.
#[test]
fn menu_walk_reads_each_jar_once() {
    let jar = build_jar(&[("com/studio/MainXlet.class", build_class(&["09999.mpls"]))]);
    let (mut disc, udf) = build_disc(vec![], vec![("00000.jar", jar)], vec![]);
    let mut counting = Counting(&mut disc, Vec::new());
    assert_eq!(resolve(&mut counting, &udf, &[]), None);
    // No playlists, so the jar's data extent is the first one laid out (2000).
    let jar_lba = udf.partition_start() + 2000;
    let reads = counting.1.iter().filter(|&&l| l == jar_lba).count();
    assert_eq!(reads, 1);
}

// A jar too large to read whole is opened in place (directory + used entries
// only), not treated as unreadable.
#[test]
fn large_jar_is_read_in_place() {
    let class = build_class(&["bd://JAR:00000/00800.mpls"]);
    let mut pad = vec![0u8; 3 * 2048 + 17];
    pad[0] = 1;
    let jar = build_jar(&[("assets/bg.png", pad), ("com/studio/MainXlet.class", class)]);
    let (mut disc, udf) = build_disc(vec![], vec![("00000.jar", jar)], vec![]);
    let (mut ids, mut budget) = (HashSet::new(), u64::MAX);
    let seen = jar::visit_jars_limited(&mut disc, &udf, 0, |_, archive| {
        harvest_candidates(archive?, &mut ids, &mut budget);
        Some(())
    });
    assert_eq!(seen, Some(()));
    assert!(ids.contains(&800), "{ids:?}");
}

// A damaged large jar with no end-of-central-directory record is rejected after
// reading only its tail, not scanned backwards chunk by chunk.
#[test]
fn large_jar_without_eocd_reads_only_its_tail() {
    let junk = vec![0xAAu8; 512 * 1024];
    let (mut disc, udf) = build_disc(vec![], vec![("00000.jar", junk)], vec![]);
    let mut counting = Counting(&mut disc, Vec::new());
    let opened = jar::visit_jars_limited(&mut counting, &udf, 0, |_, a| Some(a.is_some()));
    assert_eq!(opened, Some(false));
    assert!(counting.1.len() < 64, "read {} sectors", counting.1.len());
}

// A present EOCD whose central directory is found neither at cd_offset nor at
// eocd - cd_size is rejected up front, not handed to the zip reader's
// whole-file backward scan.
#[test]
fn large_jar_with_corrupt_cd_location_reads_a_bounded_tail() {
    let mut jar = build_jar(&[("assets/bg.png", vec![0x5Au8; 512 * 1024])]);
    let eocd = jar.len() - 22;
    assert_eq!(&jar[eocd..eocd + 4], b"PK\x05\x06");
    jar[eocd + 12..eocd + 16].copy_from_slice(&0x10u32.to_le_bytes()); // cd_size
    jar[eocd + 16..eocd + 20].copy_from_slice(&0x10u32.to_le_bytes()); // cd_offset
    let (mut disc, udf) = build_disc(vec![], vec![("00000.jar", jar)], vec![]);
    let mut counting = Counting(&mut disc, Vec::new());
    let opened = jar::visit_jars_limited(&mut counting, &udf, 0, |_, a| Some(a.is_some()));
    assert_eq!(opened, Some(false));
    assert!(counting.1.len() < 128, "read {} sectors", counting.1.len());
}

// Open a jar in place and harvest its locators (None when it did not open).
fn harvest_in_place(jar: Vec<u8>) -> Option<HashSet<u16>> {
    let (mut disc, udf) = build_disc(vec![], vec![("00000.jar", jar)], vec![]);
    let (mut ids, mut budget) = (HashSet::new(), u64::MAX);
    jar::visit_jars_limited(&mut disc, &udf, 0, |_, archive| {
        harvest_candidates(archive?, &mut ids, &mut budget);
        Some(())
    })?;
    Some(ids)
}

fn locator_jar() -> Vec<u8> {
    let class = build_class(&["00800.mpls"]);
    build_jar(&[
        ("assets/bg.png", vec![1u8; 8192]),
        ("com/studio/MainXlet.class", class),
    ])
}

// With data prepended, cd_offset is stale but the CD sits at eocd - cd_size
// (how zip readers and the JDK locate it): the jar still opens.
#[test]
fn prepended_data_jar_opens_in_place() {
    let mut jar = vec![0xEEu8; 100_000];
    jar.extend(locator_jar());
    assert!(harvest_in_place(jar).is_some_and(|ids| ids.contains(&800)));
}

// Append `comment` to a jar as its zip comment.
fn with_comment(mut jar: Vec<u8>, comment: &[u8]) -> Vec<u8> {
    let eocd = jar.len() - 22;
    jar[eocd + 20..eocd + 22].copy_from_slice(&(comment.len() as u16).to_le_bytes());
    jar.extend_from_slice(comment);
    jar
}

// Whether a jar opens in place (the EOCD pre-check passed and zip accepted it).
fn opens_in_place(jar: Vec<u8>) -> bool {
    let (mut disc, udf) = build_disc(vec![], vec![("00000.jar", jar)], vec![]);
    jar::visit_jars_limited(&mut disc, &udf, 0, |_, a| Some(a.is_some())) == Some(true)
}

// A fake EOCD signature inside the zip comment is probed, fails its checks and
// is skipped; more fakes than MAX_EOCD_PROBES are refused, not probed without
// bound. (zip itself then reads the fake as an empty archive — harmless.)
#[test]
fn fake_eocd_signatures_in_the_comment_are_bounded() {
    let fake = [b"PK\x05\x06".as_slice(), &[0u8; 18]].concat();
    assert!(opens_in_place(with_comment(locator_jar(), &fake)));
    let many = fake.repeat(jar::MAX_EOCD_PROBES + 1);
    assert!(!opens_in_place(with_comment(locator_jar(), &many)));
    let at_cap = fake.repeat(jar::MAX_EOCD_PROBES - 1);
    assert!(opens_in_place(with_comment(locator_jar(), &at_cap)));
}

// A spent inflation budget abstains instead of scanning on.
#[test]
fn exhausted_inflate_budget_abstains() {
    let class = build_class(&["00800.mpls"]);
    let jar = build_jar(&[("com/studio/MainXlet.class", class)]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", jar)],
        vec![],
    );
    assert!(resolve_with_budget(&mut disc, &udf, &[], 1 << 20).is_some());
    assert_eq!(resolve_with_budget(&mut disc, &udf, &[], 8), None);
}

// Build a minimal single-app BDJO whose AUTOSTART app has the given base_dir.
fn bdjo_with_autostart(base_dir: &str) -> Vec<u8> {
    bdjo_with_apps(&[(1, base_dir, "")])
}

// Build a BDJO with one app per `(control_code, base_dir, classpath)`; code 1 is AUTOSTART.
fn bdjo_with_apps(apps: &[(u8, &str, &str)]) -> Vec<u8> {
    fn app_string(buf: &mut Vec<u8>, s: &str) {
        buf.push(s.len() as u8);
        buf.extend_from_slice(s.as_bytes());
        if s.len().is_multiple_of(2) {
            buf.push(0);
        }
    }
    let mut b = Vec::new();
    b.extend_from_slice(b"BDJO");
    b.extend_from_slice(b"0200");
    b.extend_from_slice(&[0u8; 40]); // section-address table
    b.extend_from_slice(&[0u8; 4]); // TerminalInfo length
    b.extend_from_slice(&[0u8; 5]); // default_font
    b.extend_from_slice(&[0u8; 5]); // havi/masks + padding (40 bits)
    b.extend_from_slice(&[0u8; 4]); // AppCacheInfo length
    b.push(0); // num_item
    b.push(0); // padding
    b.extend_from_slice(&[0u8; 4]); // AccessiblePlaylists length
    b.extend_from_slice(&[0u8; 4]); // num_pl(11)+flags(2)+pad(19) = 0
    b.extend_from_slice(&[0u8; 4]); // AMT length
    b.push(apps.len() as u8); // num_app
    b.push(0); // padding
    for &(control_code, base_dir, classpath) in apps {
        // App record
        b.push(control_code);
        b.push(0); // type(4)+reserved(4)
        b.extend_from_slice(&[0u8; 4]); // org_id
        b.extend_from_slice(&[0u8; 2]); // app_id
        b.extend_from_slice(&[0u8; 10]); // descriptor tag+length
        b.push(0); // num_profile(4)+pad
        b.push(0);
        b.push(0); // priority
        b.push(0); // binding/visibility/reserved
        b.extend_from_slice(&[0u8; 2]); // app_name data_length = 0
        app_string(&mut b, ""); // icon_locator
        b.extend_from_slice(&[0u8; 2]); // icon_flags
        app_string(&mut b, base_dir); // base_dir
        app_string(&mut b, classpath); // classpath_extension
        app_string(&mut b, "com.studio.MainXlet"); // initial_class
        b.push(0); // params data_length = 0
        b.push(0); // word-align pad
    }
    b
}

// A jar of one junk "class" and one naming 00801, with 00801 on the disc.
fn jar_with_junk_class() -> Vec<u8> {
    build_jar(&[
        ("com/studio/Junk.class", b"JUNKBYTES".to_vec()),
        ("com/studio/Main.class", build_class(&["00801.mpls"])),
    ])
}

#[test]
fn tier2_abstains_when_a_class_is_unreadable() {
    let mut jar = jar_with_junk_class();
    let at = jar
        .windows(9)
        .position(|w| w == b"JUNKBYTES")
        .expect("stored payload");
    jar[at] ^= 1; // the entry now fails its CRC check
    let (mut disc, udf) = build_disc(
        vec![("00801.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", jar)],
        vec![],
    );
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

// A locator naming no playlist on the disc is no candidate.
#[test]
fn tier2_ignores_a_locator_that_is_not_on_the_disc() {
    let class = build_class(&["00800.mpls", "09999.mpls"]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", build_jar(&[("com/studio/Main.class", class)]))],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

#[test]
fn tier2_skips_a_readable_entry_that_is_no_class() {
    let (mut disc, udf) = build_disc(
        vec![("00801.mpls", build_mpls(7000, 6))],
        vec![("00000.jar", jar_with_junk_class())],
        vec![],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(801));
}

#[test]
fn tier2_reads_a_jar_named_by_the_classpath() {
    let other = build_jar(&[("com/studio/Util.class", build_class(&["unrelated"]))]);
    let named = build_jar(&[("com/studio/MainXlet.class", build_class(&["00800.mpls"]))]);
    let bdjo = bdjo_with_apps(&[(1, "00001", "/00002")]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 6))],
        vec![("00001.jar", other), ("00002.jar", named)],
        vec![("00000.bdjo", bdjo)],
    );
    let hint = resolve(&mut disc, &udf, &[]).expect("Tier-2 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

#[test]
fn an_unreadable_jar_does_not_spend_the_manifest_budget() {
    let text = "x".repeat(20_000);
    let heavy = build_jar(&[("com/studio/Menu.class", build_class(&[text.as_str()]))]);
    let manifest = build_jar(&[("app.properties", b"feature.playlist.id=00800\n".to_vec())]);
    let (mut disc, udf) = build_disc(
        vec![("00800.mpls", build_mpls(7000, 3))],
        vec![
            ("00000.jar", b"not a zip".to_vec()),
            ("00001.jar", heavy),
            ("00002.jar", manifest),
        ],
        vec![],
    );
    let hint = resolve_with_budget(&mut disc, &udf, &[], 10_000).expect("Tier-1 hint");
    assert_eq!(hint.playlist_id, Some(800));
}

#[test]
fn the_bdjo_walk_reads_a_bounded_amount() {
    use super::super::read_budget_tests::{MAX_SECTORS, data_sectors, repeats, twelve};
    let bdjo = bdjo_with_autostart("00000");
    let (mut disc, udf) = repeats("BDJO", &twelve(".bdjo"), &bdjo, 64 << 20);
    // A partial set would hide jars.
    assert!(autostart_jar_ids(&mut disc, &udf).is_empty());
    assert!(data_sectors(&disc) <= MAX_SECTORS);
}

// A jar of `manifest` (with one byte of `damage` flipped, so it fails its CRC check) and a class
// naming 00801.
fn jar_with_manifest(manifest: (&str, &[u8]), damage: Option<&[u8]>) -> Vec<u8> {
    let mut jar = build_jar(&[
        (manifest.0, manifest.1.to_vec()),
        ("com/studio/MainXlet.class", build_class(&["00801.mpls"])),
    ]);
    if let Some(text) = damage {
        let at = jar
            .windows(text.len())
            .position(|w| w == text)
            .expect("stored payload");
        jar[at] ^= 1;
    }
    jar
}

// `disc` mounted again with the list of the folder at `icb` cut short.
fn cut_list(disc: &mut MemDisc, icb: u32) -> crate::udf::UdfFs {
    let at = crate::udf::fixture::PART_START + icb;
    let mut block = [0u8; 2048];
    disc.read_sectors(at, 1, &mut block, false).expect("icb");
    block[56..64].copy_from_slice(&(1u64 << 20).to_le_bytes());
    disc.put_bytes(at, &block);
    crate::udf::read_filesystem(disc).expect("fs")
}

// A cut JAR, BDJO or PLAYLIST list may hide the jar or playlist that decides: no guess.
#[test]
fn a_cut_folder_list_gives_no_guess() {
    let hint_with = |jar: Vec<u8>, icb: u32| {
        let (mut disc, _) = build_disc(
            vec![
                ("00800.mpls", build_mpls(7000, 6)),
                ("00801.mpls", build_mpls(9000, 6)),
            ],
            vec![("00000.jar", jar)],
            vec![("00000.bdjo", bdjo_with_autostart("00000"))],
        );
        let udf = cut_list(&mut disc, icb);
        resolve(&mut disc, &udf, &[]).and_then(|h| h.playlist_id)
    };
    let class = build_class(&["00800.mpls"]);
    let guess = build_jar(&[("com/studio/MainXlet.class", class)]);
    for icb in [52, 54, 50] {
        assert_eq!(hint_with(guess.clone(), icb), None, "{icb}");
    }
    // A manifest states the feature: it is no guess.
    let dcx: &[u8] = br#"<dcx><disc><playlist id="00800" name="feature" durs="7000">
        <audio id="01" lang="eng"/><audio id="02" lang="fra"/></playlist></disc></dcx>"#;
    let manifest = jar_with_manifest(("00000/dcx.xml", dcx), None);
    assert_eq!(hint_with(manifest, 52), Some(800));
}

#[test]
fn an_unreadable_manifest_is_not_replaced_by_a_guess() {
    let dcx: &[u8] = br#"<dcx><disc><playlist id="00800" name="feature" durs="7000">
        <audio id="01" lang="eng"/><audio id="02" lang="fra"/></playlist></disc></dcx>"#;
    let props: &[u8] = b"feature.playlist.id=00800\n";
    let hint_of = |jars: Vec<(&str, Vec<u8>)>| {
        let (mut disc, udf) = build_disc(
            vec![
                ("00800.mpls", build_mpls(7000, 6)),
                ("00801.mpls", build_mpls(9000, 6)),
            ],
            jars,
            vec![],
        );
        resolve(&mut disc, &udf, &[]).and_then(|h| h.playlist_id)
    };

    let whole = jar_with_manifest(("00000/dcx.xml", dcx), None);
    assert_eq!(hint_of(vec![("00000.jar", whole)]), Some(800));

    let damaged = jar_with_manifest(("00000/dcx.xml", dcx), Some(&b"durs="[..]));
    let (got, events) = crate::testlog::capture(|| hint_of(vec![("00000.jar", damaged.clone())]));
    assert_eq!(got, None);
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.field("entry").is_some_and(|v| v.contains("dcx.xml"))),
        "{events:?}"
    );

    // A readable manifest in a later jar still answers.
    let good = build_jar(&[("app.properties", props.to_vec())]);
    let jars = vec![("00000.jar", damaged), ("00001.jar", good)];
    assert_eq!(hint_of(jars), Some(800));

    // A `.properties` that cannot be read says nothing of a feature.
    let damaged = jar_with_manifest(("app.properties", props), Some(&b"feature.playlist"[..]));
    assert_eq!(hint_of(vec![("00000.jar", damaged)]), Some(801));
}

// A manifest too large to read may name the feature, so Tier 2 must not answer in its place.
#[test]
fn an_oversized_feature_manifest_is_not_replaced_by_a_guess() {
    let mut body = br#"<dcx><disc><playlist id="00800" name="feature" durs="7000">
        <audio id="01" lang="eng"/><audio id="02" lang="fra"/></playlist></disc></dcx>"#
        .to_vec();
    body.resize(MAX_MANIFEST_BYTES + 16, b' ');
    let jar = jar_with_manifest(("00000/dcx.xml", &body), None);
    let (mut disc, udf) = build_disc(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(9000, 6)),
        ],
        vec![("00000.jar", jar)],
        vec![],
    );
    let (got, events) = crate::testlog::capture(|| resolve(&mut disc, &udf, &[]));
    assert_eq!(got, None);
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.field("entry").is_some_and(|v| v.contains("dcx.xml"))),
        "{events:?}"
    );
}

// Past the cap on autostart jars none is singled out: every jar is searched.
#[test]
fn too_many_autostart_jars_select_none() {
    let named = |n: usize| {
        let ids: Vec<String> = (0..n).map(|i| format!("{i:05}")).collect();
        let apps: Vec<_> = ids.iter().map(|id| (1, id.as_str(), "")).collect();
        let bdjo = bdjo_with_apps(&apps);
        let (mut disc, udf) = build_disc(vec![], vec![], vec![("00000.bdjo", bdjo)]);
        autostart_jar_ids(&mut disc, &udf).len()
    };
    assert_eq!(named(64), 64);
    assert_eq!(named(100), 0);
}

#[test]
fn the_candidate_playlists_are_read_within_a_budget() {
    use super::super::read_budget_tests::{MAX_SECTORS, data_sectors, repeats, twelve};
    let list = build_mpls(7000, 6);
    let (mut disc, udf) = repeats("PLAYLIST", &twelve(".mpls"), &list, 64 << 20);
    let ids: HashSet<u16> = (0..12).collect();
    assert!(tier2_score(&mut disc, &udf, &ids, &ids, &[]).is_none());
    assert!(
        data_sectors(&disc) <= MAX_SECTORS,
        "{}",
        data_sectors(&disc)
    );
}

// 00800 and 00801 of the same shape, a class naming 00801, and `loose` in /BDMV/JAR/00000.
fn disc_with_loose(loose: Vec<(&str, Vec<u8>)>) -> (MemDisc, crate::udf::UdfFs) {
    let class = build_class(&["00801.mpls"]);
    build_disc_with(
        vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(9000, 6)),
        ],
        vec![(
            "00000.jar",
            build_jar(&[("com/studio/MainXlet.class", class)]),
        )],
        vec![],
        loose,
    )
}

#[test]
fn an_unreadable_loose_manifest_is_not_replaced_by_a_guess() {
    use crate::udf::fixture::{FaultyDisc, bad_sector};
    let xml = br#"<playlist name="Feature" id="00800" aud="eng" duration="7000"/>"#;
    let (mut disc, udf) = disc_with_loose(vec![("playlists.xml", xml.to_vec())]);
    let hint = crate::labels::apply(&mut disc, &udf, &mut Vec::new());
    assert_eq!(hint.and_then(|h| h.playlist_id), Some(800));

    let at = udf
        .file_extents(&mut disc, "/BDMV/JAR/00000/playlists.xml")
        .expect("extents")[0]
        .0;
    let mut disc = FaultyDisc::new(disc, &[at], bad_sector, 0);
    let hint = crate::labels::apply(&mut disc, &udf, &mut Vec::new());
    assert_eq!(hint.and_then(|h| h.playlist_id), None);
}

#[test]
fn a_cut_jar_subfolder_gives_no_guess() {
    let (mut disc, _) = disc_with_loose(vec![("bg.png", vec![7; 16])]);
    let udf = cut_list(&mut disc, 56);
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

// `build_mpls` with a second play item that is cut off.
fn cut_mpls(secs: u32, n_audio: u8) -> Vec<u8> {
    let mut mpls = build_mpls(secs, n_audio);
    mpls[46..48].copy_from_slice(&2u16.to_be_bytes());
    mpls.extend_from_slice(&[0xFF, 0xFF]);
    mpls
}

// 00800 and 00850 as given, and a class naming both.
fn two_candidates(first: Vec<u8>, second: Vec<u8>) -> (MemDisc, crate::udf::UdfFs) {
    let class = build_class(&["00800.mpls", "00850.mpls"]);
    build_disc(
        vec![("00800.mpls", first), ("00850.mpls", second)],
        vec![(
            "00000.jar",
            build_jar(&[("com/studio/MainXlet.class", class)]),
        )],
        vec![],
    )
}

#[test]
fn a_cut_playlist_is_no_runner_up() {
    let (mut disc, udf) = two_candidates(cut_mpls(10, 2), build_mpls(4200, 2));
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
}

#[test]
fn a_cut_title_is_not_scored_by_its_length() {
    let cut = cut_mpls(40, 2);
    let (mut disc, udf) = two_candidates(cut.clone(), build_mpls(4200, 2));
    let _stash = crate::labels::stash_scope();
    let parsed = crate::mpls::parse(&cut).expect("what is left of it");
    crate::labels::stash_playlist("00800.mpls", parsed);
    let mut title = crate::disc::DiscTitle::empty();
    title.playlist = "00800.mpls".into();
    title.playlist_id = 800;
    title.duration_secs = 40.0;
    let hint = crate::labels::resolve_feature_hint(&mut disc, &udf, None, &[title]);
    assert_eq!(hint, None);
}

// A cut playlist that wins is longer still when whole: the hint stands.
#[test]
fn a_cut_winner_keeps_its_hint() {
    let (mut disc, udf) = two_candidates(cut_mpls(7000, 2), build_mpls(600, 2));
    let hint = resolve(&mut disc, &udf, &[]);
    assert_eq!(hint.and_then(|h| h.playlist_id), Some(800));
}
