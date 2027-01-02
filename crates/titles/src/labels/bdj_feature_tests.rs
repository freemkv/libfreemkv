use super::super::read_budget_tests::{MAX_SECTORS, data_sectors, repeats, twelve};
use super::super::{LabelPurpose, LabelQualifier, ReadBudget, StreamLabel, StreamLabelType};
use super::*;
use crate::test_util::bluray::{build_mpls_items, mpls, play_item, stn_entry, stored_zip_of};
use crate::testlog::capture;
use udf::Fault;
use udf::fixture::{FaultyDisc, FileSpec, MemDisc, PART_START, dir, file_with, mount};

// The labels as `S3 fra (Canadian) [PG] Commentary Forced 'Name'`: type, slot and language, then what
// else is set.
pub(in crate::labels) fn shown(labels: &[StreamLabel]) -> String {
    let shown = |l: &StreamLabel| {
        let kind = match l.stream_type {
            StreamLabelType::Audio => "A",
            StreamLabelType::Subtitle => "S",
        };
        let mut out = format!("{kind}{} {}", l.stream_number, l.language);
        if !l.variant.is_empty() {
            out += &format!(" ({})", l.variant);
        }
        if !l.codec_hint.is_empty() {
            out += &format!(" [{}]", l.codec_hint);
        }
        if l.purpose != LabelPurpose::Normal {
            out += &format!(" {:?}", l.purpose);
        }
        if l.qualifier != LabelQualifier::None {
            out += &format!(" {:?}", l.qualifier);
        }
        if !l.name.is_empty() {
            out += &format!(" '{}'", l.name);
        }
        out
    };
    labels.iter().map(shown).collect::<Vec<_>>().join(", ")
}

pub(in crate::labels) type Files<'a> = Vec<(&'a str, Vec<u8>)>;

// The smallest class with these string constants: no field and no method.
pub(in crate::labels) fn build_class(utf8: &[&str]) -> Vec<u8> {
    let mut out = b"\xCA\xFE\xBA\xBE\0\0\0\x34".to_vec();
    out.extend_from_slice(&((utf8.len() + 1) as u16).to_be_bytes());
    for s in utf8 {
        out.push(1);
        out.extend_from_slice(&(s.len() as u16).to_be_bytes());
        out.extend_from_slice(s.as_bytes());
    }
    out.extend_from_slice(&[0u8; 14]);
    out
}

// A disc with these files in /BDMV/PLAYLIST, JAR and BDJO, and `loose` in JAR/00000. The data of
// the first file, in the order playlists, loose, jars, bdjos, is at PART_START + 2000.
pub(in crate::labels) fn build_disc_with(
    playlists: Files<'_>,
    jars: Files<'_>,
    bdjos: Files<'_>,
    loose: Files<'_>,
) -> (MemDisc, UdfFs) {
    let (mut icb, mut data) = (100, 2000);
    let mut files = |list: Files<'_>| -> Vec<FileSpec> {
        let mut specs = Vec::new();
        for (name, bytes) in list {
            let blocks = bytes.len().div_ceil(2048) as u32;
            specs.push(file_with(name, icb, data, bytes, true));
            icb += 1;
            data += blocks + 1;
        }
        specs
    };
    let playlists = dir("PLAYLIST", 50, files(playlists), vec![]);
    let mut subfolders = Vec::new();
    if !loose.is_empty() {
        subfolders.push(dir("00000", LOOSE_ICB, files(loose), vec![]));
    }
    let jars = dir("JAR", 52, files(jars), subfolders);
    let mut folders = vec![playlists, jars];
    if !bdjos.is_empty() {
        folders.push(dir("BDJO", 54, files(bdjos), vec![]));
    }
    let bdmv = dir("BDMV", 12, vec![], folders);
    mount(&dir("", 10, vec![], vec![bdmv]))
}

// `text` in UTF-16, behind its byte order mark.
pub(in crate::labels) fn utf16(text: &str) -> Vec<u8> {
    let units = std::iter::once(0xFEFF).chain(text.encode_utf16());
    units.flat_map(u16::to_le_bytes).collect()
}

// The place of /BDMV/JAR/00000, for `cut_list`.
pub(in crate::labels) const LOOSE_ICB: u32 = 56;

// A disc with only `files`, in /BDMV/JAR/00000.
pub(in crate::labels) fn loose_disc(files: &[(&str, &[u8])]) -> (MemDisc, UdfFs) {
    let files = files.iter().map(|(name, body)| (*name, body.to_vec()));
    build_disc_with(vec![], vec![], vec![], files.collect())
}

// `disc` mounted again with the list of the folder at `icb` cut short.
pub(in crate::labels) fn cut_list(disc: &mut MemDisc, icb: u32) -> UdfFs {
    let at = PART_START + icb;
    let mut block = [0u8; 2048];
    disc.read_sectors(at, &mut block, false).expect("icb");
    block[56..64].copy_from_slice(&(1u64 << 20).to_le_bytes());
    disc.put_bytes(at, &block);
    udf::read_filesystem(disc).expect("fs")
}

fn build_disc(playlists: Files<'_>, jars: Files<'_>, bdjos: Files<'_>) -> (MemDisc, UdfFs) {
    build_disc_with(playlists, jars, bdjos, vec![])
}

// One play item of `secs` seconds with `n_audio` audio streams.
fn build_mpls(secs: u32, n_audio: u16) -> Vec<u8> {
    let audio: Vec<_> = (0..n_audio).map(|i| (0x1100 + i, 0x83, "eng")).collect();
    build_mpls_items(&[(b"00000", secs, &audio)])
}

// `build_mpls` cut behind its play item, where it lists a second one.
fn cut_mpls(secs: u32, n_audio: u16) -> Vec<u8> {
    let mut list = build_mpls(secs, n_audio);
    list[64..66].copy_from_slice(&2u16.to_be_bytes());
    let marks = u32::from_be_bytes(list[12..16].try_into().expect("4 bytes"));
    list.truncate(marks as usize);
    list
}

// 00800 and the longer 00801, which does not run long enough to dominate it.
fn two_features() -> Files<'static> {
    vec![
        ("00800.mpls", build_mpls(7000, 6)),
        ("00801.mpls", build_mpls(9000, 6)),
    ]
}

// A jar whose one class has these string constants.
fn xlet_jar(constants: &[&str]) -> Vec<u8> {
    stored_zip_of(&[("com/studio/MainXlet.class", build_class(constants))])
}

// A BDJO with one app per `(control_code, base_dir, classpath)`; code 1 is AUTOSTART.
fn build_bdjo(apps: &[(u8, &str, &str)]) -> Vec<u8> {
    let mut b = b"BDJO0200".to_vec();
    // The section addresses, then TerminalInfo, AppCacheInfo and AccessiblePlaylists, all
    // empty, and the length of the application table.
    b.extend_from_slice(&[0u8; 40 + 14 + 6 + 8 + 4]);
    b.extend_from_slice(&[apps.len() as u8, 0]);
    for &(control_code, base_dir, classpath) in apps {
        b.push(control_code);
        // Type, ids, descriptor, profiles, priority, binding, names, icon.
        b.extend_from_slice(&[0u8; 27]);
        for s in [base_dir, classpath, "com.studio.MainXlet"] {
            b.push(s.len() as u8);
            b.extend_from_slice(s.as_bytes());
            if s.len().is_multiple_of(2) {
                b.push(0);
            }
        }
        b.extend_from_slice(&[0, 0]); // no parameters
    }
    b
}

fn resolved(disc: (MemDisc, UdfFs), known: &[PlaylistStat]) -> Option<u16> {
    let (mut disc, udf) = disc;
    resolve(&mut disc, &udf, known)?.playlist_id
}

#[test]
fn only_a_locator_names_a_playlist() {
    for (constant, want) in [
        ("bd://JAR:00000/00800.mpls", Some(800)),
        ("00243.MPLS", Some(243)),
        ("bd://0.PLAYLIST:00800", Some(800)),
        ("800", None),
        ("theNumberIs 00800 done", None),
    ] {
        let mut ids = HashSet::new();
        scan_locator_ids(constant, &mut ids);
        assert_eq!(ids, HashSet::from_iter(want), "{constant}");
    }
}

#[test]
fn the_feature_has_several_audio_streams_and_runs_much_longer() {
    for (scored, want) in [
        (&[(800, 7000, 6)][..], Some(800)),
        (&[(800, 7000, 1)], None),
        (&[(800, 7000, 6), (801, 5000, 6)], None),
        (&[(800, 7000, 6), (801, 4000, 6)], Some(800)),
        // Exactly DOMINANCE_RATIO.
        (&[(800, 6000, 6), (801, 4000, 6)], Some(800)),
        (&[(800, 7000, 6), (801, 7000, 6)], None),
    ] {
        assert_eq!(choose_dominant(scored), want, "{scored:?}");
    }
}

#[test]
fn a_property_names_the_feature_playlist() {
    for text in [
        "menu.jar=00001\nfeature.playlist.id=00800\nfoo=bar\n",
        "featurePlaylistId=00800",
        "feature_playlist=00800.mpls",
        "main.feature.playlist.id = \"00800\"",
        "feature.playlist=bd://0.PLAYLIST:00800",
        "title.feature=00800.mpls",
        "disc.feature.file=00800.mpls",
        "feature.playlist=bd://0.PLAYLIST:00800.MARK:00001",
        // The first line names a playlist that is not on the disc.
        "feature.playlist=00012\nmain.feature.playlist=00800\n",
        // `java.util.Properties` writes a colon in a value with a backslash.
        r"feature.id=bd\://0.PLAYLIST\:00800",
    ] {
        let want = Some(FeaturePlaylistHint::for_playlist(800));
        assert_eq!(props_hint(text, &|id| id == 800), want, "{text}");
    }
}

#[test]
fn a_property_of_something_else_names_no_feature_playlist() {
    for text in [
        "version=1\nbuild=42\n",
        "playlist.count=12",
        "playlistCount=12",
        "feature.video.width=1920",
        "trailer.playlist=00010",
        "menu_playlist=00005",
        "playlist.api.version=2",
        "playlist.version=v2.1",
        "feature.playlist=PL_2_v10",
        "feature.audio.id=2",
        "main.feature.id=00800",
        // `file` alone may name a clip.
        "disc.feature.file=00800",
        "# feature.playlist.id=00800\n",
        "! feature.playlist.id=00800\n",
    ] {
        assert_eq!(props_hint(text, &|_| true), None, "{text}");
    }
}

#[test]
fn mpls_stats_counts_only_primary_audio_streams() {
    let audio = |pid| stn_entry(pid, b"\x83\x61eng");
    let subtitle = |pid| stn_entry(pid, b"\x90eng");
    // The list of the audio has one of them twice and a subtitle too. Last is secondary audio,
    // with its empty list of the audio it plays with.
    let mut streams = vec![audio(0x1100), audio(0x1100), subtitle(0x1203)];
    streams.extend((0x1200..0x1203).map(subtitle));
    streams.push([audio(0x1A00), vec![0, 0]].concat());
    let item = play_item(
        b"00000",
        0..7000 * 45_000,
        [0, 3, 3, 0, 1, 0, 0, 0],
        &streams,
    );
    let list = mpls(&[item], &[]);
    let (mut disc, udf) = build_disc(vec![("00800.mpls", list)], vec![], vec![]);
    let files = udf::FileIndex::of(udf.find_dir("/BDMV/PLAYLIST"));
    let stats = mpls_stats(&mut disc, &udf, &files, &mut ReadBudget::new(), 800);
    assert_eq!(stats, Some((7000, 1, false)));
}

#[test]
fn a_real_playlist_has_a_five_digit_stem() {
    let names = ["800.mpls", "0800a.mpls", "+0800.mpls", "00801.mpls"];
    let playlists = names.map(|name| (name, build_mpls(60, 1))).to_vec();
    let (_disc, udf) = build_disc(playlists, vec![], vec![]);
    assert!(real_playlists(&udf).eq([(801, "00801.mpls")]));
}

#[test]
fn an_embedded_playlists_xml_names_the_feature() {
    // The second one is Latin-1.
    for preview in [&b"Preview"[..], b"Pr\xE9view"] {
        let xml = [
            &br#"<playlists>
            <playlist name="Feature" id="00800" aud="eng,fra,spa" duration="7000" />
            <playlist name=""#[..],
            preview,
            br#"" id="00050" aud="eng" duration="120" /></playlists>"#,
        ];
        let jar = stored_zip_of(&[
            ("com/studio/Menu.class", build_class(&["unrelated"])),
            ("00000/playlists.xml", xml.concat()),
        ]);
        let playlists = vec![("00800.mpls", build_mpls(7000, 3))];
        let disc = build_disc(playlists, vec![("00000.jar", jar)], vec![]);
        assert_eq!(resolved(disc, &[]), Some(800));
    }
}

// Fox picks the feature with the most streams (00800); the Paramount reading of the same
// text would pick the longest one (00801).
#[test]
fn an_embedded_dcx_xml_names_the_feature() {
    let xml = br#"<dcx><disc>
            <playlist id="00800" name="feature" durs="7000">
                <audio id="01" lang="eng"/><audio id="02" lang="fra"/>
            </playlist>
            <playlist id="00801" name="feature" durs="7100"><audio id="01" lang="eng"/></playlist>
        </disc></dcx>"#;
    let jar = stored_zip_of(&[("00000/dcx.xml", xml.to_vec())]);
    let disc = build_disc(two_features(), vec![("00000.jar", jar)], vec![]);
    assert_eq!(resolved(disc, &[]), Some(800));
}

#[test]
fn the_constants_of_a_class_name_the_feature() {
    let many: Vec<String> = (0..1100).map(|i| format!("{i:05}.mpls")).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    // The one constant is the integer 800.
    let integer = [
        &b"\xCA\xFE\xBA\xBE\0\0\0\x34\0\x02\x03\0\0\x03\x20"[..],
        &[0; 14],
    ]
    .concat();
    for (what, class, want) in [
        (
            "a locator",
            build_class(&["bd://JAR:00000/00800.mpls", "some/other/String"]),
            Some(800),
        ),
        (
            "one of two locators is on the disc",
            build_class(&["00800.mpls", "09999.mpls"]),
            Some(800),
        ),
        ("not on the disc", build_class(&["09999.mpls"]), None),
        ("more than MAX_CANDIDATES", build_class(&many), None),
        ("only an integer", integer, None),
    ] {
        let playlists = vec![
            ("00800.mpls", build_mpls(7000, 6)),
            ("00801.mpls", build_mpls(120, 2)),
        ];
        let jar = stored_zip_of(&[("com/studio/MainXlet.class", class)]);
        let (mut disc, udf) = build_disc(playlists, vec![("00000.jar", jar)], vec![]);
        let want = want.map(FeaturePlaylistHint::for_playlist);
        assert_eq!(resolve(&mut disc, &udf, &[]), want, "{what}");
    }
}

// The jar 00009 names the longer 00801, so it leaves doubt wherever it is searched too.
#[test]
fn only_the_jars_of_autostart_apps_are_searched() {
    let autostart = || build_bdjo(&[(1, "00000", "")]);
    let longer = || xlet_jar(&["00801.mpls"]);
    for (what, other_jar, bdjos, want) in [
        (
            "the one app",
            longer(),
            vec![("00000.bdjo", autostart())],
            Some(800),
        ),
        (
            "an unreadable jar of no such app",
            b"not a zip".to_vec(),
            vec![("00000.bdjo", autostart())],
            Some(800),
        ),
        (
            "an app that does not start by itself",
            longer(),
            vec![(
                "00000.bdjo",
                build_bdjo(&[(1, "00000", ""), (2, "00009", "")]),
            )],
            Some(800),
        ),
        (
            "an unreadable BDJO, which may name any jar",
            longer(),
            vec![
                ("00000.bdjo", autostart()),
                ("00001.bdjo", b"garbage".to_vec()),
            ],
            None,
        ),
    ] {
        let jars = vec![
            ("00000.jar", xlet_jar(&["00800.mpls"])),
            ("00009.jar", other_jar),
        ];
        let disc = build_disc(two_features(), jars, bdjos);
        assert_eq!(resolved(disc, &[]), want, "{what}");
    }
}

#[test]
fn a_jar_named_by_the_classpath_is_searched() {
    let jars = vec![
        ("00001.jar", xlet_jar(&["unrelated"])),
        ("00002.jar", xlet_jar(&["00800.mpls"])),
    ];
    let bdjo = build_bdjo(&[(1, "00001", "/00002")]);
    let disc = build_disc(two_features(), jars, vec![("00000.bdjo", bdjo)]);
    assert_eq!(resolved(disc, &[]), Some(800));
}

// Past the cap on autostart jars none is singled out: every jar is searched.
#[test]
fn too_many_autostart_jars_select_none() {
    for (n, want) in [(64, 64), (100, 0)] {
        let ids: Vec<String> = (0..n).map(|i| format!("{i:05}")).collect();
        let apps: Vec<_> = ids.iter().map(|id| (1, id.as_str(), "")).collect();
        let bdjos = vec![("00000.bdjo", build_bdjo(&apps))];
        let (mut disc, udf) = build_disc(vec![], vec![], bdjos);
        assert_eq!(autostart_jar_ids(&mut disc, &udf).len(), want);
    }
}

// The playlist named on a disc with one class that names these `playlists`.
fn guessed(playlists: Files<'_>, known: &[PlaylistStat]) -> Option<u16> {
    let names: Vec<&str> = playlists.iter().map(|(name, _)| *name).collect();
    let jar = xlet_jar(&names);
    resolved(
        build_disc(playlists, vec![("00000.jar", jar)], vec![]),
        known,
    )
}

const KNOWN_800: PlaylistStat = PlaylistStat {
    id: 800,
    secs: 7000,
    cut: false,
    audio: 6,
};

#[test]
fn a_candidate_that_cannot_be_measured_gives_no_guess() {
    let garbage = || b"not an mpls".to_vec();
    let (unknown, known_800): (&[PlaylistStat], &[PlaylistStat]) = (&[], &[KNOWN_800]);
    for (what, first, second, known, want) in [
        ("unreadable", garbage(), build_mpls(6500, 6), unknown, None),
        (
            "unknown to the scan, short",
            build_mpls(7000, 6),
            build_mpls(20, 2),
            known_800,
            Some(800),
        ),
        (
            "unknown to the scan, unreadable",
            build_mpls(7000, 6),
            garbage(),
            known_800,
            None,
        ),
        // What the scan knows is not read again.
        ("known", garbage(), build_mpls(20, 2), known_800, Some(800)),
        (
            "a cut one may be the longer",
            cut_mpls(10, 2),
            build_mpls(4200, 2),
            unknown,
            None,
        ),
        (
            "a cut winner is longer still when whole",
            cut_mpls(7000, 2),
            build_mpls(600, 2),
            unknown,
            Some(800),
        ),
    ] {
        let playlists = vec![("00800.mpls", first), ("00801.mpls", second)];
        assert_eq!(guessed(playlists, known), want, "{what}");
    }
}

#[test]
fn candidates_past_the_read_budget_abstain() {
    for (unknown, want) in [(MAX_STAT_READS, Some(800)), (MAX_STAT_READS + 1, None)] {
        let names: Vec<String> = (0..unknown)
            .map(|i| format!("{:05}.mpls", 100 + i))
            .collect();
        let mut playlists = vec![("00800.mpls", build_mpls(7000, 6))];
        playlists.extend(names.iter().map(|n| (n.as_str(), build_mpls(20, 2))));
        assert_eq!(guessed(playlists, &[KNOWN_800]), want, "{unknown}");
    }
}

// The feature, and playlists too short for a title: what the menu walk names after a scan, and how
// many playlists it reads.
#[test]
fn a_playlist_the_scan_read_is_not_read_again() {
    let after_scan = |short: usize| {
        let names: Vec<String> = (0..short).map(|i| format!("{:05}.mpls", 100 + i)).collect();
        let mut playlists = vec![("00800.mpls", build_mpls(7000, 6))];
        playlists.extend(names.iter().map(|n| (n.as_str(), build_mpls(20, 2))));
        let constants: Vec<&str> = playlists.iter().map(|(name, _)| *name).collect();
        let jars = vec![("00000.jar", xlet_jar(&constants))];
        // Each is one sector, with one between them.
        let first = PART_START + 2000;
        let data = first..first + 2 * playlists.len() as u32;
        let (disc, udf) = build_disc(playlists, jars, vec![]);
        let mut disc = FaultyDisc::new(disc, &[], Fault::Sector, 0);
        let (titles, kept) = crate::bluray::scan_bluray_titles(&mut disc, &udf).expect("scan");
        disc.reads.clear();
        let hint = crate::labels::resolve_feature_hint(&mut disc, &udf, None, &titles, &kept);
        let reads = disc.reads.iter().filter(|&l| data.contains(l)).count();
        (hint.and_then(|h| h.playlist_id), reads)
    };
    let got = [1, MAX_STAT_READS + 1].map(after_scan);
    assert_eq!(got, [(Some(800), 0), (Some(800), 0)]);
}

#[test]
fn a_cut_title_is_not_scored_by_its_length() {
    let cut = cut_mpls(40, 2);
    let playlists = vec![
        ("00800.mpls", cut.clone()),
        ("00801.mpls", build_mpls(4200, 2)),
    ];
    let jar = xlet_jar(&["00800.mpls", "00801.mpls"]);
    let (mut disc, udf) = build_disc(playlists, vec![("00000.jar", jar)], vec![]);
    let mut title = crate::DiscTitle::empty();
    title.playlist = "00800.mpls".into();
    title.playlist_id = 800;
    title.duration_secs = 40.0;
    let titles = [title];
    // Also when the scan had no room to keep the playlist.
    for full in [false, true] {
        let mut kept = crate::mpls::Playlists::default();
        if full {
            let streams = vec![Default::default(); 65_536];
            let other = crate::mpls::Playlist {
                streams,
                ..Default::default()
            };
            kept.keep("00900.mpls", other);
        }
        let parsed = crate::mpls::parse(&cut).expect("what is left of it");
        kept.keep("00800.mpls", parsed);
        assert_eq!(kept.streams("00800.mpls").is_none(), full);
        let hint = crate::labels::resolve_feature_hint(&mut disc, &udf, None, &titles, &kept);
        assert_eq!(hint, None, "{full}");
    }
}

// `jar` with a byte of the first `text` in it flipped, so that its entry fails the CRC check.
fn damaged(mut jar: Vec<u8>, text: &[u8]) -> Vec<u8> {
    let at = memchr::memmem::find(&jar, text).expect("stored payload");
    jar[at] ^= 1;
    jar
}

// An unreadable jar or class may hold the locator of the real feature.
#[test]
fn an_unreadable_jar_or_class_gives_no_guess() {
    let junk = stored_zip_of(&[
        ("com/studio/Junk.class", b"JUNKBYTES".to_vec()),
        ("com/studio/Main.class", build_class(&["00801.mpls"])),
    ]);
    let good = ("00001.jar", xlet_jar(&["00801.mpls"]));
    for (what, jars, want) in [
        (
            "a jar",
            vec![("00000.jar", b"not a zip".to_vec()), good],
            None,
        ),
        (
            "a class",
            vec![("00000.jar", damaged(junk.clone(), b"JUNKBYTES"))],
            None,
        ),
        // It reads, and is no class: it hides nothing.
        ("no class", vec![("00000.jar", junk)], Some(801)),
    ] {
        let disc = build_disc(two_features(), jars, vec![]);
        assert_eq!(resolved(disc, &[]), want, "{what}");
    }
}

const DCX: &[u8] = br#"<dcx><disc><playlist id="00800" name="feature" durs="7000">
    <audio id="01" lang="eng"/><audio id="02" lang="fra"/></playlist></disc></dcx>"#;
const PLAYLISTS: &[u8] = br#"<playlist name="Feature" id="00800" aud="eng,fra" duration="7000"/>"#;
const PROPS: &[u8] = b"feature.playlist.id=00800\n";

// A jar with a manifest and a class that names 00801.
fn jar_with_manifest(name: &str, manifest: &[u8]) -> Vec<u8> {
    stored_zip_of(&[
        (name, manifest.to_vec()),
        ("com/studio/MainXlet.class", build_class(&["00801.mpls"])),
    ])
}

#[test]
fn a_feature_manifest_that_cannot_be_read_is_not_replaced_by_a_guess() {
    let oversized = |manifest: &[u8]| {
        let mut body = manifest.to_vec();
        body.resize(MAX_MANIFEST_BYTES + 16, b' ');
        body
    };
    let absent = |manifest: &[u8]| {
        let text = String::from_utf8_lossy(manifest);
        text.replace("00800", "00012").into_bytes()
    };
    let dcx = |body: &[u8]| jar_with_manifest("00000/dcx.xml", body);
    let list = |body: &[u8]| jar_with_manifest("00000/playlists.xml", body);
    let props = |body: &[u8]| jar_with_manifest("app.properties", body);
    let good = stored_zip_of(&[("app.properties", PROPS.to_vec())]);
    for (what, jars, want, warns) in [
        ("whole", vec![dcx(DCX)], Some(800), false),
        (
            "a `.version` with the property",
            vec![jar_with_manifest("menu.version", PROPS)],
            Some(800),
            false,
        ),
        ("damaged", vec![damaged(dcx(DCX), b"durs=")], None, true),
        (
            "a damaged playlists.xml",
            vec![damaged(list(PLAYLISTS), b"duration=")],
            None,
            true,
        ),
        ("oversized", vec![dcx(&oversized(DCX))], None, true),
        (
            "damaged, and a readable one in a later jar",
            vec![damaged(dcx(DCX), b"durs="), good],
            Some(800),
            true,
        ),
        // Any other `.properties` says nothing of a feature.
        (
            "damaged properties",
            vec![damaged(props(PROPS), b"feature.playlist")],
            Some(801),
            false,
        ),
        (
            "oversized properties",
            vec![props(&oversized(PROPS))],
            Some(801),
            false,
        ),
        (
            "a playlist that is not on the disc",
            vec![props(&absent(PROPS))],
            Some(801),
            false,
        ),
        (
            "a dcx.xml playlist that is not on the disc",
            vec![dcx(&absent(DCX))],
            Some(801),
            false,
        ),
        (
            "a playlists.xml playlist that is not on the disc",
            vec![list(&absent(PLAYLISTS))],
            Some(801),
            false,
        ),
    ] {
        let jars = ["00000.jar", "00001.jar"].into_iter().zip(jars).collect();
        let disc = build_disc(two_features(), jars, vec![]);
        let (got, events) = capture(|| resolved(disc, &[]));
        assert_eq!(got, want, "{what}");
        let warned = events.iter().any(|e| {
            e.level == tracing::Level::WARN && e.field("entry").is_some_and(|v| v.contains(".xml"))
        });
        assert_eq!(warned, warns, "{what}: {events:?}");
    }
}

#[test]
fn an_unreadable_loose_manifest_is_not_replaced_by_a_guess() {
    let xml = br#"<playlist name="Feature" id="00800" aud="eng" duration="7000"/>"#;
    let (mut disc, udf) = build_disc_with(
        two_features(),
        vec![("00000.jar", xlet_jar(&["00801.mpls"]))],
        vec![],
        vec![("playlists.xml", xml.to_vec())],
    );
    let hint = crate::labels::apply(&mut disc, &udf, &mut Vec::new());
    assert_eq!(hint.and_then(|h| h.playlist_id), Some(800));

    let at = udf
        .file_extents(&mut disc, "/BDMV/JAR/00000/playlists.xml")
        .expect("extents")[0]
        .0;
    let mut disc = FaultyDisc::new(disc, &[at], Fault::Sector, 0);
    let hint = crate::labels::apply(&mut disc, &udf, &mut Vec::new());
    assert_eq!(hint.and_then(|h| h.playlist_id), None);
}

// A cut list may hide the jar, app, playlist or loose manifest that decides.
#[test]
fn a_cut_folder_list_gives_no_guess() {
    let hint_with = |jar: Vec<u8>, icb: Option<u32>| {
        let (mut disc, mut udf) = build_disc_with(
            two_features(),
            vec![("00000.jar", jar)],
            vec![("00000.bdjo", build_bdjo(&[(1, "00000", "")]))],
            vec![("bg.png", vec![7; 16])],
        );
        if let Some(icb) = icb {
            udf = cut_list(&mut disc, icb);
        }
        resolved((disc, udf), &[])
    };
    assert_eq!(hint_with(xlet_jar(&["00800.mpls"]), None), Some(800));
    for icb in [50, 52, 54, LOOSE_ICB] {
        let hint = hint_with(xlet_jar(&["00800.mpls"]), Some(icb));
        assert_eq!(hint, None, "{icb}");
    }
    // A manifest states the feature: it is no guess.
    let manifest = jar_with_manifest("00000/dcx.xml", DCX);
    assert_eq!(hint_with(manifest, Some(52)), Some(800));
}

#[test]
fn a_spent_inflate_budget_gives_no_guess() {
    let jars = vec![("00000.jar", xlet_jar(&["00800.mpls"]))];
    let (mut disc, udf) = build_disc(two_features(), jars, vec![]);
    assert!(resolve_with_budget(&mut disc, &udf, &[], 1 << 20).is_some());
    assert_eq!(resolve_with_budget(&mut disc, &udf, &[], 8), None);
}

#[test]
fn the_log_says_once_why_nothing_is_guessed() {
    let names: Vec<String> = (0..1100).map(|i| format!("{i:05}.mpls")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let unknown = &names[..MAX_STAT_READS + 1];
    let short = unknown.iter().map(|name| (*name, build_mpls(20, 2)));
    let unreadable = vec![("00800.mpls", b"not an mpls".to_vec())];
    let good = || xlet_jar(&["00800.mpls"]);
    let bad_manifest = damaged(jar_with_manifest("00000/dcx.xml", DCX), b"durs=");
    let much = INFLATE_BUDGET;
    for (what, playlists, jar, budget, want) in [
        ("a guess", two_features(), good(), much, None),
        (
            "an unreadable manifest",
            two_features(),
            bad_manifest,
            much,
            Some("an embedded manifest cannot be read"),
        ),
        (
            "an unreadable jar",
            two_features(),
            b"not a zip".to_vec(),
            much,
            Some("a jar cannot be read"),
        ),
        (
            "a spent budget",
            two_features(),
            good(),
            8,
            Some("the jars hold more than is searched"),
        ),
        (
            "more than MAX_CANDIDATES",
            two_features(),
            xlet_jar(&names),
            much,
            Some("the menus name too many playlists"),
        ),
        (
            "an unreadable playlist",
            unreadable,
            good(),
            much,
            Some("playlist 00800 cannot be read"),
        ),
        (
            "more than MAX_STAT_READS",
            short.collect(),
            xlet_jar(unknown),
            much,
            Some("the menus name too many playlists the scan did not keep"),
        ),
    ] {
        let (mut disc, udf) = build_disc(playlists, vec![("00000.jar", jar)], vec![]);
        let (hint, events) = capture(|| resolve_with_budget(&mut disc, &udf, &[], budget));
        let told = events
            .iter()
            .filter(|e| e.message().contains("not guessed"));
        let told: Vec<_> = told.map(|e| (e.level, e.field("why"))).collect();
        let line = want.map(|why| (tracing::Level::WARN, Some(why)));
        assert_eq!(told, Vec::from_iter(line), "{what}");
        assert_eq!(hint.is_some(), want.is_none(), "{what}");
    }
}

// After an unreadable jar no class is inflated any more: the budget is left for manifests.
#[test]
fn an_unreadable_jar_does_not_spend_the_manifest_budget() {
    let jars = vec![
        ("00000.jar", b"not a zip".to_vec()),
        ("00001.jar", xlet_jar(&["x".repeat(20_000).as_str()])),
        (
            "00002.jar",
            stored_zip_of(&[("app.properties", PROPS.to_vec())]),
        ),
    ];
    let (mut disc, udf) = build_disc(two_features(), jars, vec![]);
    let hint = resolve_with_budget(&mut disc, &udf, &[], 10_000);
    assert_eq!(hint, Some(FeaturePlaylistHint::for_playlist(800)));
}

#[test]
fn the_bdjo_walk_reads_a_bounded_amount() {
    let bdjo = build_bdjo(&[(1, "00000", "")]);
    let (mut disc, udf) = repeats("BDJO", &twelve(".bdjo"), &bdjo, 64 << 20);
    // A partial set would hide jars.
    assert!(autostart_jar_ids(&mut disc, &udf).is_empty());
    assert!(data_sectors(&disc) <= MAX_SECTORS);
}

#[test]
fn the_candidate_playlists_are_read_within_a_budget() {
    let list = build_mpls(7000, 6);
    let (mut disc, udf) = repeats("PLAYLIST", &twelve(".mpls"), &list, 64 << 20);
    let ids: HashSet<u16> = (0..12).collect();
    assert!(tier2_score(&mut disc, &udf, &ids, &ids, &[]).is_err());
    let read = data_sectors(&disc);
    assert!(read <= MAX_SECTORS, "{read}");
}

// Both tiers share one pass over the jars.
#[test]
fn each_jar_is_read_once() {
    let jars = vec![("00000.jar", xlet_jar(&["09999.mpls"]))];
    let (disc, udf) = build_disc(vec![], jars, vec![]);
    let mut disc = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    assert_eq!(resolve(&mut disc, &udf, &[]), None);
    let jar = disc.reads.iter().filter(|&&l| l == PART_START + 2000);
    assert_eq!(jar.count(), 1);
}

// The sectors read from a disc.
struct Counting(MemDisc, usize);

impl SectorRead for Counting {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> std::io::Result<usize> {
        self.1 += buf.len() / 2048;
        self.0.read_sectors(lba, buf, retry)
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }
}

// The ids in a jar opened in place, as one too large to read whole is, and the sectors that took;
// no ids if it does not open.
fn harvest_in_place(jar: Vec<u8>) -> (Option<HashSet<u16>>, usize) {
    let (disc, udf) = build_disc(vec![], vec![("00000.jar", jar)], vec![]);
    let mut disc = Counting(disc, 0);
    let (mut ids, mut budget) = (HashSet::new(), u64::MAX);
    let opened = jar::visit_jars_limited(&mut disc, &udf, 0, |_, archive| {
        harvest_candidates(archive?, &mut ids, &mut budget);
        Some(())
    });
    (opened.map(|()| ids), disc.1)
}

// A picture of `len` bytes, then a class that names 00800.
fn locator_jar(len: usize) -> Vec<u8> {
    stored_zip_of(&[
        ("assets/bg.png", vec![0x5A; len]),
        ("com/studio/MainXlet.class", build_class(&["00800.mpls"])),
    ])
}

#[test]
fn a_jar_opened_in_place_gives_its_locators() {
    let jar = locator_jar(3 * 2048 + 17);
    // With data before it the stated offset of the directory is wrong, but the directory still
    // ends where its end record starts.
    let prepended = [vec![0xEE; 100_000], jar.clone()].concat();
    for jar in [jar, prepended] {
        assert_eq!(harvest_in_place(jar).0, Some(HashSet::from([800])));
    }
}

// Not searched backwards to its start for a directory.
#[test]
fn a_jar_without_a_directory_costs_only_its_tail() {
    // The directory is neither at the stated offset nor before its end record.
    let mut misplaced = locator_jar(512 * 1024);
    let size_and_offset = misplaced.len() - 22 + 12;
    misplaced[size_and_offset..][..8].copy_from_slice(&[0x10, 0, 0, 0, 0x10, 0, 0, 0]);
    for (jar, most) in [(vec![0xAA; 512 * 1024], 64), (misplaced, 128)] {
        let (ids, read) = harvest_in_place(jar);
        assert_eq!(ids, None);
        assert!(read < most, "read {read} sectors");
    }
}

// A false end record in the comment is passed over, up to MAX_EOCD_PROBES records in all.
#[test]
fn false_end_records_in_the_comment_are_bounded() {
    let record = [b"PK\x05\x06".as_slice(), &[0u8; 18]].concat();
    let most = jar::MAX_EOCD_PROBES;
    for (count, opens) in [(1, true), (most - 1, true), (most + 1, false)] {
        let comment = record.repeat(count);
        let mut jar = locator_jar(8192);
        let length = jar.len() - 2;
        jar[length..].copy_from_slice(&(comment.len() as u16).to_le_bytes());
        jar.extend(comment);
        assert_eq!(harvest_in_place(jar).0.is_some(), opens, "{count}");
    }
}
