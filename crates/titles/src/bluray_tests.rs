use super::*;
use crate::EpisodeEvidence;
use crate::test_util::bluray::*;
use crate::testlog::CapturedEvent;
use udf::Fault;
use udf::fixture::*;

const MINUTE: u32 = 60 * 45_000;

// The stream file of a clip, and its `.clpi` stating `packets`, its data 1000 behind the clip's.
// The File Entries stand from 100 upward, two to a clip.
fn clip_files(ext: &str, clips: &[(&str, u32, u32, u32)]) -> (Vec<FileSpec>, Vec<FileSpec>) {
    (100..)
        .step_by(2)
        .zip(clips)
        .map(|(icb, &(name, sectors, packets, at))| {
            let size = u64::from(sectors) * 2048;
            let clpi = build_clpi(packets);
            (
                file(&format!("{name}.{ext}"), icb, at, size, true),
                file_with(&format!("{name}.clpi"), icb + 1, at + 1000, clpi, false),
            )
        })
        .unzip()
}

// A disc of `clips`: name, sectors, packets, data LBA.
fn bd(clips: &[(&str, u32, u32, u32)]) -> (MemDisc, UdfFs) {
    let mut disc = MemDisc::new();
    let (streams, clpis) = clip_files("m2ts", clips);
    let fs = lay_bdmv(&mut disc, streams, vec![], clpis, vec![]);
    (disc, fs)
}

// Clip 00001: 100 sectors at 5000, its `.clpi` at 6000.
fn one_clip() -> (MemDisc, UdfFs) {
    bd(&[("00001", 100, 400, 5000)])
}

// Clip 00001 as a 3D file of 1000 sectors, its packet count that of one eye.
fn bd_3d() -> (MemDisc, UdfFs) {
    let mut disc = MemDisc::new();
    let (ssif, clpis) = clip_files("ssif", &[("00001", 1000, 400, 5000)]);
    let fs = lay_bdmv(&mut disc, vec![], ssif, clpis, vec![]);
    (disc, fs)
}

// A playlist of one play item per clip, each of `ticks`.
fn plays(clips: &[&[u8; 5]], ticks: u32) -> Vec<u8> {
    let item = |clip: &&[u8; 5]| play_item(clip, 0..ticks, [0; 8], &[]);
    mpls(&clips.iter().map(item).collect::<Vec<_>>(), &[])
}

fn title_of(reader: &mut dyn SectorRead, fs: &UdfFs, data: &[u8]) -> Option<DiscTitle> {
    BdScan::new(fs)
        .title_of(reader, "00001.mpls", data)
        .expect("scan")
}

// The title whose one play item lists `entries`, `counts` of each kind.
fn title_with(counts: [u8; 8], entries: &[Vec<u8>]) -> DiscTitle {
    let (mut disc, fs) = one_clip();
    let data = mpls(&[play_item(b"00001", 0..MINUTE, counts, entries)], &[]);
    title_of(&mut disc, &fs, &data).expect("title")
}

fn scan_titles(reader: &mut dyn SectorRead, fs: &UdfFs) -> Vec<DiscTitle> {
    scan_bluray_titles(reader, fs).expect("scan").0
}

// What `f` returns, and the warnings it gives about a clip.
fn clip_warnings<T>(f: impl FnOnce() -> T) -> (T, Vec<CapturedEvent>) {
    let (out, mut events) = crate::testlog::capture(f);
    events.retain(|e| e.level == tracing::Level::WARN && e.field("clip").is_some());
    (out, events)
}

fn extents_of(t: &DiscTitle) -> Vec<(u32, u32)> {
    let pair = |e: &Extent| (e.start_lba, e.sector_count);
    t.extents.iter().map(pair).collect()
}

// The disc with the folder at `icb` stating 52 bytes more than its extents hold.
fn cut_folder(disc: &mut MemDisc, icb: u32) -> UdfFs {
    let mut entry = disc.sector(PART_START + icb);
    let len = u64::from_le_bytes(entry[56..64].try_into().expect("8 bytes"));
    entry[56..64].copy_from_slice(&(len + 52).to_le_bytes());
    disc.put(PART_START + icb, entry);
    udf::read_filesystem(disc).expect("fs")
}

fn videos(t: &DiscTitle) -> Vec<u16> {
    t.video_streams().map(|v| v.pid).collect()
}

#[test]
fn a_playlist_under_30_seconds_is_no_title() {
    let (mut disc, fs) = one_clip();
    assert!(title_of(&mut disc, &fs, &plays(&[b"00001"], 29 * 45_000)).is_none());
    let t = title_of(&mut disc, &fs, &plays(&[b"00001"], 30 * 45_000)).expect("title");
    assert!((t.duration_secs - 30.0).abs() < 1e-6);
    assert_eq!(t.content_format, ContentFormat::BdTs);
}

#[test]
fn a_file_that_is_no_playlist_is_logged() {
    let (mut disc, fs) = one_clip();
    let (t, events) = crate::testlog::capture(|| title_of(&mut disc, &fs, &[0; 100]));
    assert!(t.is_none());
    let line = events
        .iter()
        .find(|e| e.target == "titles")
        .expect("a line");
    assert_eq!(line.level, tracing::Level::WARN);
    assert_eq!(line.field("error"), Some("damaged playlist"));
}

// `.m2ts`, `.fmts` (AACS 2.1) or a `.ssif` among them: the packets give the size.
#[test]
fn a_clip_gives_its_extents_size_and_times() {
    for ext in CLIP_STREAM_EXTS {
        let mut disc = MemDisc::new();
        let (streams, clpis) = clip_files(ext, &[("00001", 1000, 4000, 5000)]);
        let fs = lay_bdmv(&mut disc, streams, vec![], clpis, vec![]);
        let item = play_item(b"00001", 45_000..76 * 45_000, [0; 8], &[]);
        let t = title_of(&mut disc, &fs, &mpls(&[item], &[])).expect(ext);
        assert_eq!(t.size_bytes, 4000 * 192, "{ext}");
        assert_eq!(extents_of(&t), [(PART_START + 5000, 1000)], "{ext}");
        let [clip] = &t.clips[..] else {
            panic!("{ext}: {:?}", t.clips)
        };
        assert!(clip.marks_on_pes_clock);
        assert_eq!(clip.source_packets, 4000);
        assert!((clip.duration_secs - 75.0).abs() < 1e-6);
    }
}

// A count no file of its size can hold would make a short clip the largest title of the disc.
#[test]
fn a_false_packet_count_does_not_make_a_clip_larger_than_its_file() {
    let (mut disc, fs) = bd(&[("00001", 1000, u32::MAX, 5000), ("00002", 500, 2000, 9000)]);
    let t = title_of(&mut disc, &fs, &plays(&[b"00001", b"00002"], MINUTE)).expect("title");
    assert_eq!(t.size_bytes, 1000 * 2048 + 2000 * 192);
}

// A clip played again keeps its entry and its segment, but its data counts once.
#[test]
fn a_repeated_clip_counts_its_data_once() {
    let (mut disc, fs) = bd(&[("00001", 1000, 4000, 5000), ("00002", 500, 2000, 9000)]);
    let items = [
        play_item(b"00001", 0..MINUTE, [0; 8], &[]),
        play_item(b"00001", MINUTE..2 * MINUTE, [0; 8], &[]),
        play_item(b"00002", 0..MINUTE, [0; 8], &[]),
        play_item(b"00001", 0..MINUTE, [0; 8], &[]),
    ];
    let t = title_of(&mut disc, &fs, &mpls(&items, &[])).expect("title");
    assert_eq!(
        extents_of(&t),
        [(PART_START + 5000, 1000), (PART_START + 9000, 500)]
    );
    assert_eq!(t.size_bytes, (4000 + 2000) * 192);
    let first = Some((0, 1000 * 2048));
    let second = Some((1000 * 2048, 1500 * 2048));
    let spans: Vec<_> = t.clips.iter().map(|c| c.feed_span).collect();
    assert_eq!(spans, [first, first, second, first]);
    let segments = &t.selection_evidence.segments;
    let segments: Vec<_> = segments
        .iter()
        .map(|s| (s.unit.as_str(), s.start, s.end))
        .collect();
    assert_eq!(
        segments,
        [
            ("00001", 0, 2_700_000),
            ("00001", 2_700_000, 5_400_000),
            ("00002", 0, 2_700_000),
            ("00001", 0, 2_700_000),
        ]
    );
}

// A descriptor of no length ends the list (ECMA-167 4/12): the one behind it is not the file's.
#[test]
fn the_extents_of_a_clip_are_kept_in_order() {
    let ads = [
        (5000, 300 * 2048),
        (7000, 200 * 2048),
        (0, 0),
        (8000, 99 * 2048),
    ];
    let streams = vec![
        file_ads("00001.m2ts", 100, &ads, true),
        file("00002.m2ts", 101, 9000, 500 * 2048, true),
    ];
    let clpis = vec![
        file_with("00001.clpi", 102, 6000, build_clpi(4000), false),
        file_with("00002.clpi", 103, 6100, build_clpi(2000), false),
    ];
    let mut disc = MemDisc::new();
    let fs = lay_bdmv(&mut disc, streams, vec![], clpis, vec![]);
    let t = title_of(&mut disc, &fs, &plays(&[b"00001", b"00002"], MINUTE)).expect("title");
    assert_eq!(
        extents_of(&t),
        [
            (PART_START + 5000, 300),
            (PART_START + 7000, 200),
            (PART_START + 9000, 500),
        ]
    );
    assert_eq!(t.clips[0].feed_span, Some((0, 500 * 2048)));
    assert_eq!(t.clips[1].feed_span, Some((500 * 2048, 1000 * 2048)));
}

#[test]
fn extents_without_sectors_or_at_lba_0_are_not_usable() {
    let usable: Vec<_> = usable_extents(&[(100, 2), (200, 0), (0, 5), (300, 3)])
        .map(|e| (e.start_lba, e.sector_count))
        .collect();
    assert_eq!(usable, [(100, 2), (300, 3)]);
}

#[test]
fn a_clip_without_data_is_logged_and_adds_nothing() {
    let (mut disc, fs) = bd(&[("00001", 0, 4000, 5000), ("00002", 500, 2000, 9000)]);
    let mut scan = BdScan::new(&fs);
    let data = plays(&[b"00001", b"00002"], MINUTE);
    let (t, warned) = clip_warnings(|| scan.title_of(&mut disc, "00001.mpls", &data));
    let t = t.expect("scan").expect("title");
    assert_eq!(t.size_bytes, 2000 * 192);
    assert_eq!(t.extents.len(), 1);
    assert_eq!(t.clips[0].feed_span, None);
    assert_eq!(t.clips[1].feed_span, Some((0, 500 * 2048)));
    assert!(!scan.complete);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("cause"), Some("no sectors"));
    assert_eq!(warned[0].field("clip"), Some("\"00001\""));
}

// The packet count is a hint: without it the clip is sized by its extents, with one warning.
#[test]
fn a_clip_without_a_packet_count_is_sized_by_its_extents() {
    for (clpi, bad, cause) in [
        (build_clpi(0), None, None),
        (vec![0; 60], None, Some("damaged clip information file")),
        (
            build_clpi(4000),
            Some(PART_START + 8000),
            Some("read failed"),
        ),
    ] {
        let mut disc = MemDisc::new();
        let fs = two_playlist_bd_fs_with_clpi(&mut disc, clpi);
        let mut src = FaultyDisc::new(disc, bad.as_slice(), Fault::Sector, 0);
        let (titles, warned) = clip_warnings(|| scan_titles(&mut src, &fs));
        assert_eq!(titles.len(), 2, "{cause:?}");
        for t in &titles {
            assert_eq!(t.size_bytes, 1000 * 2048, "{cause:?}");
            assert_eq!(t.clips[0].source_packets, 0);
        }
        let causes: Vec<_> = warned.iter().map(|e| e.field("cause")).collect();
        assert_eq!(causes, Vec::from_iter(cause.map(Some)));
    }
}

// The title would state the clip's running time with none of its data.
#[test]
fn a_title_with_a_lost_clip_is_dropped_and_says_why() {
    let stream = || file("00001.m2ts", 100, 5000, 4096, false);
    let clpi = || file_with("00001.clpi", 102, 8000, build_clpi(4000), false);
    // A part that was never recorded (ECMA-167 4/14.14.1.1, type 1), then the rest.
    let mut hole = build_file_icb_ads(&[(4999, 2048), (5000, 4096)], false);
    hole[219] |= 0x40;
    for (streams, clpis, icb, cause) in [
        (vec![stream()], vec![], None, "no such file"),
        (vec![], vec![clpi()], None, "no such file"),
        (
            vec![stream()],
            vec![clpi()],
            Some(hole),
            "a part was never recorded",
        ),
        (
            vec![stream()],
            vec![clpi()],
            Some([0; 2048]),
            "damaged file system entry",
        ),
    ] {
        let mut disc = MemDisc::new();
        let fs = lay_bdmv(&mut disc, streams, vec![], clpis, vec![]);
        if let Some(icb) = icb {
            disc.put_bytes(PART_START + 100, &icb);
        }
        let data = plays(&[b"00001"], MINUTE);
        let (t, warned) = clip_warnings(|| title_of(&mut disc, &fs, &data));
        assert!(t.is_none(), "{cause}");
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!(warned[0].field("clip"), Some("\"00001\""));
        assert_eq!(warned[0].field("cause"), Some(cause));
    }
}

// Its `.clpi` may only be unlisted, and it is no more than a hint.
#[test]
fn a_clip_missing_from_a_cut_clip_info_folder_is_sized_by_its_extents() {
    let mut disc = MemDisc::new();
    lay_bdmv(
        &mut disc,
        vec![file("00001.m2ts", 100, 5000, 4096, false)],
        vec![],
        vec![file_with("00002.clpi", 102, 8000, build_clpi(4000), false)],
        vec![],
    );
    let fs = cut_folder(&mut disc, 24);
    let data = plays(&[b"00001"], MINUTE);
    let (t, warned) = clip_warnings(|| title_of(&mut disc, &fs, &data));
    let t = t.expect("title");
    assert_eq!(t.size_bytes, 4096);
    assert_eq!(t.clips[0].source_packets, 0);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].field("cause"), Some("no such file"));
}

#[test]
fn every_playlist_dropped_for_a_missing_clip_is_said() {
    let (mut disc, fs) = one_clip();
    let data = plays(&[b"00099"], MINUTE);
    let mut scan = BdScan::new(&fs);
    for name in ["00001.mpls", "00002.mpls", "00003.mpls"] {
        let (t, warned) = clip_warnings(|| scan.title_of(&mut disc, name, &data));
        assert!(t.expect("scan").is_none());
        assert_eq!(warned.len(), 1, "{name}: {warned:?}");
        assert_eq!(warned[0].field("clip"), Some("\"00099\""));
    }
}

// Clip 00001 as an `.m2ts` of 1000 sectors (File Entry at 100) and a `.ssif` of `size` (at 104).
fn two_file_clip(size: u64) -> (MemDisc, UdfFs) {
    let mut disc = MemDisc::new();
    let fs = lay_bdmv(
        &mut disc,
        vec![file("00001.m2ts", 100, 5000, 1000 * 2048, true)],
        vec![file("00001.ssif", 104, 6000, size, false)],
        vec![file_with("00001.clpi", 102, 8000, build_clpi(4000), false)],
        vec![],
    );
    (disc, fs)
}

#[test]
fn a_damaged_3d_file_leaves_the_2d_one_and_is_logged() {
    let (mut disc, fs) = two_file_clip(4096);
    disc.put_bytes(PART_START + 104, &[0; 2048]);
    let data = plays(&[b"00001"], MINUTE);
    let mut scan = BdScan::new(&fs);
    let mut cost = || {
        let before = scan.room;
        let (t, warned) = clip_warnings(|| scan.title_of(&mut disc, "00001.mpls", &data));
        let t = t.expect("scan").expect("title");
        assert_eq!(extents_of(&t), [(PART_START + 5000, 1000)]);
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!(warned[0].field("clip"), Some("\"00001\""));
        assert_eq!(warned[0].field("cause"), Some("damaged file system entry"));
        before - scan.room
    };
    // The resolution is kept for the next title: its list is paid for once.
    let (first, second) = (cost(), cost());
    assert_eq!(first - second, std::mem::size_of::<Extent>());
}

#[test]
fn an_empty_3d_file_hides_neither_the_2d_one_nor_its_failure() {
    let (mut disc, fs) = two_file_clip(0);
    let video = [stn_entry(0x1011, &[0x1B, 0x10])];
    let item = play_item(b"00001", 0..MINUTE, [1, 0, 0, 0, 0, 0, 0, 0], &video);
    let data = mpls(&[item], &[]);
    let t = title_of(&mut disc, &fs, &data).expect("title");
    assert_eq!(extents_of(&t), [(PART_START + 5000, 1000)]);
    assert_eq!(videos(&t), [0x1011]);
    let mut src = FaultyDisc::new(disc, &[PART_START + 100], Fault::Sector, 0);
    assert!(title_of(&mut src, &fs, &data).is_none());
}

#[test]
fn video_attributes_give_format_rate_and_range() {
    use ColorSpace as C;
    use HdrFormat as H;
    for (attributes, codec, hdr, color_space) in [
        (&[0x1B, 0x63][..], Codec::H264, H::Sdr, C::Unknown),
        (&[0x24, 0x63, 0x12], Codec::Hevc, H::Hdr10, C::Bt2020),
        (
            &[0x24, 0x63, 0x12, 0x40],
            Codec::Hevc,
            H::Hdr10Plus,
            C::Bt2020,
        ),
        (&[0x24, 0x63, 0x21], Codec::Hevc, H::DolbyVision, C::Bt709),
        // The flag means HDR10+ only over HDR10.
        (
            &[0x24, 0x63, 0x22, 0x40],
            Codec::Hevc,
            H::DolbyVision,
            C::Bt2020,
        ),
    ] {
        let t = title_with([1, 0, 0, 0, 0, 0, 0, 0], &[stn_entry(0x1011, attributes)]);
        let v = t.video_streams().next().expect("video");
        assert_eq!((v.pid, v.codec), (0x1011, codec));
        assert_eq!(
            (v.hdr, v.color_space),
            (hdr, color_space),
            "{attributes:02x?}"
        );
        assert_eq!(v.resolution, Resolution::R1080p);
        assert_eq!(v.frame_rate, FrameRate::F25);
    }
}

#[test]
fn audio_attributes_give_channels_and_rate() {
    for (coding, format_rate, channels, rate, hz) in [
        (0x81, 0x64, AudioChannels::Surround51, SampleRate::S96, 96e3),
        // A DTS-HD rate is that of its extension, behind the one of its core.
        (0x86, 0x6E, AudioChannels::Unknown, SampleRate::S48_96, 96e3),
        (
            0x86,
            0x6C,
            AudioChannels::Unknown,
            SampleRate::S48_192,
            192e3,
        ),
    ] {
        let entry = stn_entry(0x1100, &[coding, format_rate, b'e', b'n', b'g']);
        let t = title_with([0, 1, 0, 0, 0, 0, 0, 0], &[entry]);
        let a = t.audio_streams().next().expect("audio");
        assert_eq!((a.channels, a.sample_rate), (channels, rate));
        assert_eq!(a.sample_rate.hz(), hz);
    }
}

// audio_format 6 claims no count: DTS-HD / DD+ (up to 7.1) stay Unknown, not 5.1.
#[test]
fn multi_channel_audio_format_is_not_claimed_as_5_1_for_7_1_capable_codecs() {
    for c in [Codec::DtsHdMa, Codec::DtsHdHr, Codec::Ac3Plus] {
        assert_eq!(playlist_channels(6, c), AudioChannels::Unknown, "{c:?}");
        assert_eq!(playlist_channels(3, c), AudioChannels::Stereo, "{c:?}");
    }
    for c in [Codec::Ac3, Codec::Dts, Codec::TrueHd, Codec::Lpcm] {
        assert_eq!(playlist_channels(6, c), AudioChannels::Surround51, "{c:?}");
    }
}

#[test]
fn stn_entries_become_the_streams_of_their_group() {
    let audio =
        |pid, coding, lang: &str| stn_entry(pid, &[&[coding, 0x21][..], lang.as_bytes()].concat());
    let graphics =
        |pid, coding, lang: &str| stn_entry(pid, &[&[coding][..], lang.as_bytes()].concat());
    let video = |pid| stn_entry(pid, &[0x24, 0x63]);
    let t = title_with(
        [1, 5, 1, 0, 1, 1, 1, 1],
        &[
            video(0x1011),
            audio(0x1100, 0x81, "eng"),
            // No PID, or a menu, is no track: it would shift the labels of those behind it.
            audio(0, 0x81, "deu"),
            graphics(0x1400, 0x91, "spa"),
            // A subtitle listed among the audio.
            graphics(0x1101, 0x90, "jpn"),
            audio(0x1102, 0x81, "fra"),
            graphics(0x1200, 0x90, "fra"),
            // A subtitle of the picture in picture is none of the film.
            graphics(0x1A20, 0x90, "eng"),
            [audio(0x1A00, 0x83, "eng"), vec![0; 2]].concat(),
            [video(0x1B00), vec![0; 4]].concat(),
            video(0x1015),
        ],
    );
    let got: Vec<_> = t
        .streams
        .iter()
        .map(|s| match s {
            Stream::Video(v) => ("video", v.pid, v.codec, String::new(), v.secondary),
            Stream::Audio(a) => ("audio", a.pid, a.codec, a.language.to_string(), a.secondary),
            Stream::Subtitle(s) => ("sub", s.pid, s.codec, s.language.to_string(), s.forced),
        })
        .collect();
    let row =
        |kind, pid, codec, lang: &str, secondary| (kind, pid, codec, lang.to_string(), secondary);
    assert_eq!(
        got,
        [
            row("video", 0x1011, Codec::Hevc, "", false),
            row("audio", 0x1100, Codec::Ac3, "eng", false),
            row("sub", 0x1101, Codec::Pgs, "jpn", false),
            row("audio", 0x1102, Codec::Ac3, "fra", false),
            row("sub", 0x1200, Codec::Pgs, "fra", false),
            row("audio", 0x1A00, Codec::TrueHd, "eng", true),
            row("video", 0x1B00, Codec::Hevc, "", true),
            row("video", 0x1015, Codec::Hevc, "", true),
        ]
    );
}

#[test]
fn sd_video_reports_its_unknown_aspect() {
    // 480i, then 1080p.
    for (format_rate, sd) in [(0x10, true), (0x60, false)] {
        let (t, events) = crate::testlog::capture(|| {
            title_with(
                [1, 0, 0, 0, 0, 0, 0, 0],
                &[stn_entry(0x1011, &[0x1B, format_rate])],
            )
        });
        assert_eq!(
            t.video_streams().next().expect("video").display_aspect,
            None
        );
        let warned = events.iter().any(|e| {
            e.level == tracing::Level::WARN
                && e.field("pid") == Some("4113")
                && e.field("secondary") == Some("false")
        });
        assert_eq!(warned, sd, "{events:?}");
    }
}

// Each title over a 3D clip gets the second view, once, and the size of both, also where the
// clip was resolved for an earlier title.
#[test]
fn every_playlist_over_a_3d_clip_is_3d() {
    let (mut disc, fs) = bd_3d();
    let view = |pid| stn_entry(pid, &[0x1B, 0x10]);
    let mut scan = BdScan::new(&fs);
    for (name, counts, listed) in [
        ("00800.mpls", [1, 0, 0, 0, 0, 0, 0, 0], vec![view(0x1011)]),
        ("00801.mpls", [1, 0, 0, 0, 0, 0, 0, 0], vec![view(0x1011)]),
        // The playlist lists the second view itself.
        (
            "00802.mpls",
            [1, 0, 0, 0, 0, 1, 0, 0],
            vec![view(0x1011), [view(0x1012), vec![0; 4]].concat()],
        ),
    ] {
        let own_view = listed.len() == 2;
        let data = mpls(&[play_item(b"00001", 0..MINUTE, counts, &listed)], &[]);
        let t = scan.title_of(&mut disc, name, &data).expect("scan");
        let t = t.expect("title");
        assert_eq!(videos(&t), [0x1011, 0x1012], "{name}");
        assert_eq!(t.size_bytes, 1000 * 2048, "{name}");
        let second = t.video_streams().nth(1).expect("second view");
        assert!(second.secondary, "{name}");
        assert_eq!(second.codec, Codec::H264, "{name}");
        assert_eq!(second.label == MVC_DEPENDENT_LABEL, !own_view, "{name}");
    }
}

#[test]
fn entry_marks_become_chapters_on_the_title_clock() {
    let secs = |s: u32| s * 45_000;
    let items = [
        play_item(b"00001", secs(50)..secs(110), [0; 8], &[]),
        play_item(b"00001", secs(10)..secs(70), [0; 8], &[]),
    ];
    let marks = [
        (2, 0, secs(50)), // a link point
        (1, 0, 0),        // before its item starts
        (1, 0, secs(80)),
        (0, 0, secs(90)),  // reserved
        (1, 99, secs(90)), // no such item
        (1, 1, secs(10)),
        (1, 1, secs(15)),
    ];
    let (mut disc, fs) = one_clip();
    let t = title_of(&mut disc, &fs, &mpls(&items, &marks)).expect("title");
    let names: Vec<&str> = t.chapters.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["1", "2", "3", "4"]);
    for (chapter, want) in t.chapters.iter().zip([0.0, 30.0, 60.0, 65.0]) {
        assert!((chapter.time_secs - want).abs() < 1e-6, "{chapter:?}");
    }
}

#[test]
fn the_playlist_id_is_the_number_of_an_mpls_file() {
    let (mut disc, fs) = one_clip();
    let data = plays(&[b"00001"], MINUTE);
    for (name, id) in [("00800.MPLS", 800), ("MENU.mpls", 0), ("00800zzzzz", 0)] {
        let t = BdScan::new(&fs).title_of(&mut disc, name, &data);
        let t = t.expect("scan").expect("title");
        assert_eq!((t.playlist_id, t.playlist.as_str()), (id, name));
    }
}

#[test]
fn a_disc_without_playlist_files_has_no_titles() {
    let (mut disc, fs) = one_clip();
    assert!(scan_titles(&mut disc, &fs).is_empty());
    // A playlist by its content, but not by its name.
    let (streams, clpis) = clip_files("m2ts", &[("00001", 100, 400, 5000)]);
    let data = plays(&[b"00001"], 120 * MINUTE);
    let lists = vec![file_with("00800.dat", 110, 30000, data, false)];
    let fs = lay_bdmv(&mut disc, streams, vec![], clpis, lists);
    assert!(scan_titles(&mut disc, &fs).is_empty());
}

#[test]
fn an_unreadable_playlist_costs_its_own_title_only() {
    let mut disc = MemDisc::new();
    let fs = two_playlist_bd_fs(&mut disc);
    let mut src = FaultyDisc::new(disc, &[PART_START + 30000], Fault::Sector, 0);
    let titles = scan_titles(&mut src, &fs);
    assert_eq!(titles.len(), 1);
    assert_eq!(titles[0].playlist, "00801.mpls");
}

// The path finds the first file of a name, in any case, and every later reader goes by it.
#[test]
fn a_playlist_name_listed_twice_is_one_title() {
    for second in ["00800.mpls", "00800.MPLS"] {
        let (streams, clpis) = clip_files("m2ts", &[("00001", 100, 400, 5000)]);
        let list = |minutes: u32| plays(&[b"00001"], minutes * MINUTE);
        let lists = vec![
            file_with("00800.mpls", 110, 30000, list(120), false),
            file_with(second, 111, 40000, list(60), false),
        ];
        let mut disc = MemDisc::new();
        let fs = lay_bdmv(&mut disc, streams, vec![], clpis, lists);
        let titles = scan_titles(&mut disc, &fs);
        let found: Vec<_> = (titles.iter())
            .map(|t| (t.playlist.as_str(), t.duration_secs))
            .collect();
        assert_eq!(found, [("00800.mpls", 7200.0)], "{second}");
    }
}

// A read that was stopped is no defect of the disc: the scan must not end as one with fewer
// titles. The second playlist, the `.clpi`, and the File Entry of the stream file.
#[test]
fn a_stop_ends_the_scan() {
    for at in [40000, 8000, 100] {
        let mut disc = MemDisc::new();
        let fs = two_playlist_bd_fs(&mut disc);
        let mut src = FaultyDisc::new(disc, &[PART_START + at], Fault::Ended, 0);
        let res = scan_bluray_titles(&mut src, &fs).map(|(titles, _)| titles.len());
        assert!(matches!(&res, Err(e) if e.ends(&src)), "{at}: {res:?}");
    }
}

// Both titles over one clip share its packet count, extents and id, each found once. Of the
// `.clpi` only the first sector is read: the next one fails.
#[test]
fn a_clip_is_read_once_per_scan() {
    let mut clpi = build_clpi(4000);
    clpi.resize(3 * 2048, 0xA5);
    let mut disc = MemDisc::new();
    let fs = two_playlist_bd_fs_with_clpi(&mut disc, clpi);
    let mut src = FaultyDisc::new(disc, &[PART_START + 8001], Fault::Sector, 0);
    let titles = scan_titles(&mut src, &fs);
    assert_eq!(src.failures, 0);
    for at in [8000, 100] {
        let reads = src.reads.iter().filter(|&&lba| lba == PART_START + at);
        assert_eq!(reads.count(), 1, "{at}");
    }
    let [a, b] = &titles[..] else {
        panic!("{} titles", titles.len())
    };
    assert_eq!(extents_of(a), [(PART_START + 5000, 1000)]);
    assert_eq!(a.extents, b.extents);
    assert_eq!((a.size_bytes, b.size_bytes), (4000 * 192, 4000 * 192));
    let id = &a.clips[0].clip_id;
    assert_eq!(id, "00001");
    assert!(std::ptr::eq(id.as_str(), b.clips[0].clip_id.as_str()));
    for segment in &b.selection_evidence.segments {
        assert!(std::ptr::eq(id.as_str(), segment.unit.as_str()));
    }
}

#[test]
fn a_repeated_play_item_reads_nothing_more() {
    let reads = [1, 6].map(|items| {
        let (disc, fs) = one_clip();
        let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
        title_of(&mut src, &fs, &plays(&vec![b"00001"; items], MINUTE)).expect("title");
        src.reads.len()
    });
    assert_eq!(reads[0], reads[1]);
}

#[test]
fn a_scan_holds_a_bounded_number_of_records() {
    let (mut disc, fs) = one_clip();
    let data = plays(&[b"00001"; 2000], 45_000);
    let mut scan = BdScan::new(&fs);
    let mut titles = Vec::new();
    for _ in 0..40 {
        titles.extend(scan.title_of(&mut disc, "00001.mpls", &data).expect("scan"));
    }
    assert!(!titles.is_empty());
    let clips: usize = titles.iter().map(|t| t.clips.len()).sum();
    assert!(clips * std::mem::size_of::<Clip>() <= 4 << 20, "{clips}");
    assert!(!scan.complete);
}

#[test]
fn the_playlists_of_one_scan_are_read_up_to_a_limit() {
    let mut data = plays(&[b"00001"], 120 * MINUTE);
    data.resize(1536 * 1024, 0);
    // Six names over one 1.5 MiB file: 4 MiB hold two readings of it.
    let lists = (801..=806)
        .map(|i| file_with(&format!("00{i}.mpls"), 110, 30000, data.clone(), false))
        .collect();
    let (streams, clpis) = clip_files("m2ts", &[("00001", 100, 400, 5000)]);
    let mut disc = MemDisc::new();
    let fs = lay_bdmv(&mut disc, streams, vec![], clpis, lists);
    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    assert_eq!(scan_titles(&mut src, &fs).len(), 2);
    let starts = src.reads.iter().filter(|&&lba| lba == PART_START + 30000);
    assert_eq!(starts.count(), 2);
}

// Thirty clips whose `.clpi` all fail, played by ten playlists: the repeats are shared.
#[test]
fn failing_clip_files_share_the_scans_repeats() {
    let names: Vec<String> = (1..=30).map(|i| format!("{i:05}")).collect();
    let clips: Vec<_> = (0..)
        .zip(&names)
        .map(|(i, name)| (name.as_str(), 4, 5000, 5000 + i * 10))
        .collect();
    let bad: Vec<u32> = (0..30).map(|i| PART_START + 6000 + i * 10).collect();
    let ids: Vec<&[u8; 5]> = names
        .iter()
        .map(|name| name.as_bytes().try_into().expect("five digits"))
        .collect();
    let data = plays(&ids, 2 * 45_000);

    let (disc, fs) = bd(&clips);
    let mut src = FaultyDisc::new(disc, &bad, Fault::Sector, 0);
    let mut scan = BdScan::new(&fs);
    let (_, warned) = clip_warnings(|| {
        for _ in 0..10 {
            let t = scan.title_of(&mut src, "00001.mpls", &data);
            assert!(t.expect("scan").is_some());
        }
    });
    assert!(src.failures <= 38, "{}", src.failures);
    assert_eq!(warned.len(), 30);
}

// Twenty playlists over a clip with one bad sector: it is read at most eight times; a lost
// stream file is logged for every playlist, a lost `.clpi` once.
#[test]
fn a_failing_clip_file_is_read_at_most_eight_times() {
    // The clip's `.clpi` data, then its stream file's File Entry.
    for (at, kept, warnings) in [(6000, true, 1), (100, false, 20)] {
        let (disc, fs) = one_clip();
        let mut src = FaultyDisc::new(disc, &[PART_START + at], Fault::Sector, 0);
        let data = plays(&[b"00001"; 60], 45_000);
        let mut scan = BdScan::new(&fs);
        let (_, warned) = clip_warnings(|| {
            for _ in 0..20 {
                let t = scan.title_of(&mut src, "00001.mpls", &data);
                assert_eq!(t.expect("scan").is_some(), kept);
            }
        });
        assert!(src.failures <= 8, "{at}: {}", src.failures);
        assert_eq!(warned.len(), warnings, "{at}: {warned:?}");
    }
}

// The play-all 00800 over the episodes 00001 to 00003, each a playlist of its own.
fn episode_playlists() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("00001.mpls", episodes(&[b"00001"])),
        ("00002.mpls", episodes(&[b"00002"])),
        ("00003.mpls", episodes(&[b"00003"])),
        ("00800.mpls", episodes(&[b"00001", b"00002", b"00003"])),
    ]
}

fn episodes(clips: &[&[u8; 5]]) -> Vec<u8> {
    plays(clips, 20 * MINUTE)
}

// A playlist of three episodes, cut inside the third.
fn cut_after_two(clips: [&[u8; 5]; 3]) -> Vec<u8> {
    let whole = episodes(&clips);
    let marks = u32::from_be_bytes(whole[12..16].try_into().expect("4 bytes")) as usize;
    whole[..marks - 38].to_vec()
}

// The clips 00001 to 00004, the last in no episode, and `playlists`, the File Entry of their
// folder at 26 and their data from 30000, 100 apart.
fn episodes_disc(playlists: &[(&str, Vec<u8>)]) -> (MemDisc, UdfFs) {
    let (streams, clpis) = clip_files(
        "m2ts",
        &[
            ("00001", 1000, 4000, 5000),
            ("00002", 1000, 4000, 10000),
            ("00003", 1000, 4000, 15000),
            ("00004", 1000, 4000, 20000),
        ],
    );
    let lists = (0..)
        .zip(playlists)
        .map(|(i, (name, data))| file_with(name, 120 + i, 30000 + 100 * i, data.clone(), false))
        .collect();
    let mut disc = MemDisc::new();
    let fs = lay_bdmv(&mut disc, streams, vec![], clpis, lists);
    (disc, fs)
}

fn scan_episodes(playlists: &[(&str, Vec<u8>)]) -> Vec<DiscTitle> {
    let (mut disc, fs) = episodes_disc(playlists);
    scan_titles(&mut disc, &fs)
}

// Whether the titles are 00800 and the three episodes, in its order and on one shared roster.
fn has_roster(titles: &[DiscTitle]) -> bool {
    let mut rosters = Vec::new();
    let rows: Vec<_> = titles
        .iter()
        .map(|t| match &t.selection_evidence.episodes {
            EpisodeEvidence::Authored {
                roster,
                title_count: 4,
                ordinal,
            } if &**roster == "bd-playall-partition-v1:800" => {
                rosters.push(roster);
                (t.playlist_id, *ordinal)
            }
            _ => (t.playlist_id, Some(usize::MAX)),
        })
        .collect();
    rows == [(1, Some(0)), (2, Some(1)), (3, Some(2)), (800, None)]
        && rosters
            .iter()
            .all(|r| std::sync::Arc::ptr_eq(r, rosters[0]))
}

fn assert_no_roster(titles: &[DiscTitle]) {
    for t in titles {
        let episodes = &t.selection_evidence.episodes;
        assert_eq!(*episodes, EpisodeEvidence::Unknown, "{}", t.playlist);
    }
}

#[test]
fn a_play_all_gives_its_episodes_a_roster() {
    let mut playlists = episode_playlists();
    assert!(has_roster(&scan_episodes(&playlists)));
    // A menu is filtered on purpose, not lost.
    playlists.push(("00900.mpls", plays(&[b"00001"], 5 * 45_000)));
    assert!(has_roster(&scan_episodes(&playlists)));
    // A piece up to a second short of its own playlist is still that episode.
    let piece = |clip, ticks| play_item(clip, 0..ticks, [0; 8], &[]);
    for (short, same) in [(9384, true), (45_000, true), (45_001, false)] {
        let trimmed = [
            piece(b"00001", 20 * MINUTE),
            piece(b"00002", 20 * MINUTE - short),
            piece(b"00003", 20 * MINUTE),
        ];
        playlists[3].1 = mpls(&trimmed, &[]);
        let titles = scan_episodes(&playlists);
        assert_eq!(has_roster(&titles), same, "{short}");
        if !same {
            assert_no_roster(&titles);
        }
    }
}

// What is lost or cut could be a play-all of its own.
#[test]
fn a_lost_or_cut_playlist_holds_the_roster() {
    let mut shuffled = episodes(&[b"00001", b"00002", b"00003"]);
    shuffled[45] = 3;
    for (name, data, titles) in [
        ("00900.mpls", b"MPLS0200 not a playlist".to_vec(), 4),
        ("00900.mpls", episodes(&[b"00001", b"00009"]), 4),
        // The two pieces left would prove a roster without the third episode.
        (
            "00800.mpls",
            cut_after_two([b"00001", b"00002", b"00003"]),
            4,
        ),
        // Shorter than the play-all, over a clip of no episode.
        ("00900.mpls", cut_after_two([b"00004"; 3]), 5),
        ("00800.mpls", shuffled, 4),
    ] {
        let mut playlists = episode_playlists();
        playlists.retain(|p| p.0 != name);
        playlists.push((name, data));
        let found = scan_episodes(&playlists);
        assert_eq!(found.len(), titles, "{name}");
        assert_no_roster(&found);
    }
}

#[test]
fn an_unreadable_playlist_holds_the_roster() {
    let mut playlists = episode_playlists();
    playlists.push(("00900.mpls", episodes(&[b"00001", b"00002"])));
    let (disc, fs) = episodes_disc(&playlists);
    let mut src = FaultyDisc::new(disc, &[PART_START + 30400], Fault::Sector, 0);
    let titles = scan_titles(&mut src, &fs);
    assert_eq!(titles.len(), 4);
    assert_no_roster(&titles);
}

// A menu, which would be no title, in a file as large as all that one scan reads.
#[test]
fn a_playlist_past_the_read_limit_holds_the_roster() {
    let mut playlists = episode_playlists();
    let mut menu = plays(&[b"00001"], 5 * 45_000);
    menu.resize(MAX_PLAYLIST_BYTES as usize, 0);
    playlists.push(("00900.mpls", menu));
    let titles = scan_episodes(&playlists);
    assert_eq!(titles.len(), 4);
    assert_no_roster(&titles);
}

#[test]
fn a_cut_playlist_folder_holds_the_roster() {
    let (mut disc, _) = episodes_disc(&episode_playlists());
    let fs = cut_folder(&mut disc, 26);
    let titles = scan_titles(&mut disc, &fs);
    assert_eq!(titles.len(), 4);
    assert_no_roster(&titles);
}

// Random (2), shuffled (3) and cut playlists do not play their items in order.
#[test]
fn only_a_whole_sequential_playlist_has_segments() {
    let (mut disc, fs) = episodes_disc(&[]);
    let typed = |kind| {
        let mut data = episodes(&[b"00001", b"00002"]);
        data[45] = kind;
        data
    };
    for (data, segments) in [
        (typed(1), 2),
        (typed(2), 0),
        (typed(3), 0),
        (typed(0), 0),
        (cut_after_two([b"00001", b"00002", b"00003"]), 0),
    ] {
        let t = title_of(&mut disc, &fs, &data).expect("title");
        assert_eq!(t.clips.len(), 2);
        assert_eq!(t.selection_evidence.segments.len(), segments);
    }
}

// It hides an unknown running time.
#[test]
fn an_item_that_ends_before_it_starts_leaves_the_scan_incomplete() {
    let (mut disc, fs) = one_clip();
    let (start, end) = (900_000, 450_000);
    let data = mpls(&[play_item(b"00001", start..end, [0; 8], &[])], &[]);
    let mut scan = BdScan::new(&fs);
    let t = scan.title_of(&mut disc, "00001.mpls", &data).expect("scan");
    assert!(t.is_none() && !scan.complete);
}
