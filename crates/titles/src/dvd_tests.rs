use super::*;
use crate::bytes::be16;
use crate::test_util::dvd::*;
use crate::test_util::extent;
use crate::testlog::{CapturedEvent, capture};
use crate::{EpisodeEvidence, Resolution};
use udf::fixture::{FaultyDisc, MemDisc};

// The disc of most tests: the VMG is its first file, title set 1's IFO the second.
const IFO_LBA: u32 = file_lba(1);

fn scan_files(files: &[(&str, &[u8])]) -> (Vec<DiscTitle>, Option<u16>, DiscRegion) {
    let (mut disc, udf) = video_ts_disc(files);
    scan_dvd_titles(&mut disc, &udf).expect("scan")
}

fn scan_disc(vmg: &[u8], vts: &[u8]) -> Vec<DiscTitle> {
    scan_files(&[("VIDEO_TS.IFO", vmg), ("VTS_01_0.IFO", vts)]).0
}

// Title 1 of title set 1, as a title of `chapters`.
fn scan_vts(vts: &[u8], chapters: u16) -> DiscTitle {
    scan_disc(&build_vmg(&[(chapters, 1, 1)]), vts).remove(0)
}

fn diag_lines(events: &[CapturedEvent]) -> Vec<&str> {
    let diag = events.iter().filter(|e| e.target == "freemkv::diag");
    diag.map(CapturedEvent::message).collect()
}

fn spans(extents: &[Extent]) -> Vec<(u32, u32)> {
    let span = |e: &Extent| (e.start_lba, e.sector_count);
    extents.iter().map(span).collect()
}

// The PID and language of each audio and subtitle track.
fn tracks(title: &DiscTitle) -> Vec<(u16, &str)> {
    let tracks = title.streams.iter().filter_map(|s| match s {
        Stream::Audio(a) => Some((a.pid, a.language.as_str())),
        Stream::Subtitle(s) => Some((s.pid, s.language.as_str())),
        _ => None,
    });
    tracks.collect()
}

fn audio(title: &DiscTitle) -> Vec<&AudioStream> {
    let audio = title.streams.iter().filter_map(|s| match s {
        Stream::Audio(a) => Some(a),
        _ => None,
    });
    audio.collect()
}

fn subtitles(title: &DiscTitle) -> Vec<&SubtitleStream> {
    let subtitles = title.streams.iter().filter_map(|s| match s {
        Stream::Subtitle(s) => Some(s),
        _ => None,
    });
    subtitles.collect()
}

// ── Streams ─────────────────────────────────────────────────────────────────

const NTSC_16X9: u8 = 0x0C;
// The first two attribute bytes of an audio stream.
const AC3_6CH: (u8, u8) = (0x00, 0x05);
const DTS_6CH: (u8, u8) = (0xC0, 0x05);
const DTS_2CH: (u8, u8) = (0xC0, 0x01);
const LPCM_2CH: (u8, u8) = (0x80, 0x01);
const MP2_2CH: (u8, u8) = (0x40, 0x01);
// Coding mode 3, with an extension stream, and 1, which is reserved.
const MP2_EXT_6CH: (u8, u8) = (0x60, 0x05);
const RESERVED_2CH: (u8, u8) = (0x20, 0x01);

fn aud(format: (u8, u8), language: &[u8; 2]) -> (u8, u8, [u8; 2]) {
    (format.0, format.1, *language)
}

// Whether one of `lines` has all of `words`.
fn says(lines: &[&str], words: &[&str]) -> bool {
    let has_all = |line: &&str| words.iter().all(|word| line.contains(word));
    words.is_empty() || lines.iter().any(has_all)
}

// The number of a physical audio stream is that of the PGC's control table and not its place.
#[test]
fn audio_tracks_are_the_streams_the_pgc_plays() {
    for (streams, ast, want, line) in [
        (
            &[aud(AC3_6CH, b"en")][..],
            &[0x8100][..],
            &[(0xBD81, "eng")][..],
            &["tag=dvd.aroute", "title=1 idx=0", "ast=0x8100 pid=0xBD81"][..],
        ),
        // Bits 14-11 are reserved.
        (
            &[aud(DTS_6CH, b"en"), aud(AC3_6CH, b"fr")],
            &[0xFA00, 0x8300],
            &[(0xBD8A, "eng"), (0xBD83, "fra")],
            &[],
        ),
        // The first is absent; two tracks cannot share the PID of one stream.
        (
            &[
                aud(AC3_6CH, b"en"),
                aud(AC3_6CH, b"fr"),
                aud(AC3_6CH, b"de"),
            ],
            &[0x0000, 0x8200, 0x8200],
            &[(0xBD82, "fra")],
            &["tag=dvd.astctl", "id=0xBD82 kept=\"fra\" dropped=\"deu\""],
        ),
        // None is present: rather than no sound, each has the number of its place.
        (
            &[aud(AC3_6CH, b"en"), aud(DTS_6CH, b"fr")],
            &[0, 0],
            &[(0xBD80, "eng"), (0xBD89, "fra")],
            &[
                "tag=dvd.astctl",
                "declared=2 present=0 -> positional routing",
            ],
        ),
        // MPEG audio has a PES id of its own, and an extension the one beside it.
        (
            &[aud(MP2_2CH, &[0, 0]), aud(MP2_2CH, &[0, 0])],
            &[0x8000, 0x8100],
            &[(0xC0, "und"), (0xC1, "und")],
            &[],
        ),
        (
            &[aud(MP2_2CH, b"en"), aud(MP2_2CH, b"fr")],
            &[0x0000, 0x8300],
            &[(0xC3, "fra")],
            &[],
        ),
        (
            &[aud(MP2_EXT_6CH, b"en"), aud(MP2_2CH, b"fr")],
            &[0x8300, 0x8100],
            &[(0xC3, "eng"), (0xD3, "eng"), (0xC1, "fra")],
            &[],
        ),
        (
            &[aud(MP2_EXT_6CH, b"en"), aud(MP2_2CH, b"fr")],
            &[0x0000, 0x8000],
            &[(0xC0, "fra")],
            &[],
        ),
        // An unknown coding has no PID: each gets one that nothing else has.
        (
            &[aud(RESERVED_2CH, b"en"), aud(RESERVED_2CH, b"fr")],
            &[0x8000, 0x8100],
            &[(0xBD00, "eng"), (0xBD01, "fra")],
            &[],
        ),
    ] {
        let mut vts = build_vts(0, 0x00, streams, &[], &[(0, 9)], false);
        set_ast(&mut vts, ast);
        let (title, events) = capture(|| scan_vts(&vts, 1));
        assert_eq!(tracks(&title), want, "{streams:x?} {ast:x?}");
        for a in audio(&title) {
            assert_eq!(a.is_mp2_extension(), a.pid == 0xD3, "{a:?}");
        }
        let lines = diag_lines(&events);
        assert!(says(&lines, line), "{line:?}: {lines:?}");
    }
}

#[test]
fn audio_tracks_have_their_codec_and_channels() {
    for (second, codec, pid) in [
        (DTS_2CH, Codec::Dts, 0xBD89),
        (LPCM_2CH, Codec::Lpcm, 0xBDA1),
    ] {
        let streams = [aud(AC3_6CH, b"en"), aud(second, b"fr")];
        let title = scan_vts(&build_vts(0, 0x00, &streams, &[], &[(0, 9)], false), 1);
        let got: Vec<_> = (audio(&title).iter())
            .map(|a| (a.pid, a.codec, a.channels.count()))
            .collect();
        assert_eq!(got, [(0xBD80, Codec::Ac3, 6), (pid, codec, 2)]);
    }

    // LPCM at 96 kHz; and an extension stream, whose channels the disc does not give.
    let streams = [aud((0x80, 0x11), b"en"), aud(MP2_EXT_6CH, b"fr")];
    let title = scan_vts(&build_vts(0, 0x00, &streams, &[], &[(0, 9)], false), 1);
    let got: Vec<_> = (audio(&title).iter())
        .map(|a| (a.pid, a.sample_rate, a.channels))
        .collect();
    let want = [
        (0xBDA0, SampleRate::S96, AudioChannels::Stereo),
        (0xC1, SampleRate::S48, AudioChannels::Surround51),
        (0xD1, SampleRate::S48, AudioChannels::Unknown),
    ];
    assert_eq!(got, want);
}

// So is the number of a subpicture, which is another one for each shape of the picture.
#[test]
fn subtitle_tracks_are_the_streams_the_pgc_plays() {
    for (video, streams, spst, want, line) in [
        (
            NTSC_16X9,
            &[*b"en", *b"fr"][..],
            &[0x8000_0102, 0x8003_0405][..],
            &[(0x20, "eng"), (0x23, "fra")][..],
            &[][..],
        ),
        (
            0x00,
            &[*b"en", *b"de"],
            &[0x8500_0000, 0x8200_0000],
            &[(0x25, "eng"), (0x22, "deu")],
            &[],
        ),
        (
            NTSC_16X9,
            &[*b"en", *b"es", *b"it"],
            &[0x0000_0000, 0x8001_0100, 0x8001_0100],
            &[(0x21, "spa")],
            &["tag=dvd.spstctl", "id=0x21 kept=\"spa\" dropped=\"ita\""],
        ),
        (
            NTSC_16X9,
            &[*b"en", *b"fr"],
            &[0, 0],
            &[],
            &["tag=dvd.spstctl", "declared=2 present=0"],
        ),
    ] {
        let mut vts = build_vts(0, video, &[], streams, &[(0, 9)], true);
        set_spst(&mut vts, spst);
        let (title, events) = capture(|| scan_vts(&vts, 1));
        assert_eq!(tracks(&title), want, "{spst:x?}");
        let lines = diag_lines(&events);
        assert!(says(&lines, line), "{line:?}: {lines:?}");
    }
}

#[test]
fn subtitle_tracks_share_the_palette() {
    let streams = [*b"en", *b"fr", *b"de"];
    let title = scan_vts(&build_vts(0, 0x00, &[], &streams, &[(0, 9)], true), 1);
    assert_eq!(
        tracks(&title),
        [(0x20, "eng"), (0x21, "fra"), (0x22, "deu")]
    );
    let subtitles = subtitles(&title);
    let palette = subtitles[0].codec_data.as_ref().expect("a palette");
    assert!(palette.starts_with(b"size: 720x480\npalette: "));
    for s in &subtitles {
        assert_eq!(s.codec, Codec::DvdSub);
        let data = s.codec_data.as_ref().expect("a palette");
        assert!(std::sync::Arc::ptr_eq(palette, data), "copied");
    }
}

// The code extension is the logical stream's, whichever physical stream that plays.
#[test]
fn labels_follow_the_routed_stream() {
    let streams = [aud(AC3_6CH, b"en"), aud(AC3_6CH, b"en")];
    let mut vts = build_vts(0, 0x00, &streams, &[*b"de", *b"de"], &[(0, 9)], false);
    vts[0x204 + 8 + 5] = 3; // audio 1: director's comments
    vts[0x256 + 6 + 5] = 9; // subpicture 1: forced
    set_ast(&mut vts, &[0x8100, 0x8000]);
    set_spst(&mut vts, &[0x8100_0000, 0x8000_0000]);
    let title = scan_vts(&vts, 1);
    let got: Vec<_> = (audio(&title).iter()).map(|a| (a.pid, a.purpose)).collect();
    let want = [
        (0xBD81, LabelPurpose::Normal),
        (0xBD80, LabelPurpose::Commentary),
    ];
    assert_eq!(got, want);
    let got: Vec<_> = (subtitles(&title).iter())
        .map(|s| (s.pid, s.forced, s.qualifier))
        .collect();
    let want = [
        (0x21, false, LabelQualifier::None),
        (0x20, true, LabelQualifier::Forced),
    ];
    assert_eq!(got, want);
}

#[test]
fn a_code_extension_is_a_purpose_or_a_qualifier() {
    use LabelPurpose::*;
    let purposes = [0, 1, 2, 3, 4, 5].map(audio_purpose);
    let want = [Normal, Normal, Descriptive, Commentary, Commentary, Normal];
    assert_eq!(purposes, want);

    for ext in [0, 1, 2, 3, 13, 14, 15] {
        assert_eq!(
            subpicture_label(ext),
            (false, LabelQualifier::None),
            "{ext}"
        );
    }
    for ext in [5, 6, 7] {
        assert_eq!(subpicture_label(ext), (false, LabelQualifier::Sdh), "{ext}");
    }
    assert_eq!(subpicture_label(9), (true, LabelQualifier::Forced));
}

#[test]
fn the_video_track_has_the_rate_and_color_of_its_tv_system() {
    for (attributes, codec, rate, resolution, color, aspect) in [
        (
            0x1C,
            Codec::Mpeg1,
            FrameRate::F25,
            Resolution::R576i,
            ColorSpace::Bt470bg,
            (16, 9),
        ),
        (
            0x00,
            Codec::Mpeg2,
            FrameRate::F29_97,
            Resolution::R480i,
            ColorSpace::Smpte170m,
            (4, 3),
        ),
    ] {
        let title = scan_vts(&build_vts(0, attributes, &[], &[], &[(0, 9)], false), 1);
        let Stream::Video(v) = &title.streams[0] else {
            panic!("{:?}", title.streams);
        };
        assert_eq!(v.pid, 0xE0);
        assert_eq!(v.codec, codec);
        assert_eq!(v.frame_rate, rate);
        assert_eq!(v.resolution, resolution);
        assert_eq!(v.color_space, color);
        assert_eq!(v.display_aspect, Some(aspect));
    }
}

// ── Versions of a title ─────────────────────────────────────────────────────

// Two titles in a set of German and English audio and three subtitles. The German title marks its
// audio and the unnamed subtitle, the English one its own and both named subtitles.
fn two_versions(second_cells: [(u32, u32); 2]) -> Vec<DiscTitle> {
    let streams = [aud(AC3_6CH, b"de"), aud(AC3_6CH, b"en")];
    let subtitles = [*b"de", *b"en", [0, 0]];
    let build = |cells: [(u32, u32); 2], ast: [u16; 2], spst: [u32; 3]| {
        let mut vts = build_vts(0, NTSC_16X9, &streams, &subtitles, &cells, true);
        set_ast(&mut vts, &ast);
        set_spst(&mut vts, &spst);
        let pgc = pgc_at(&vts, 0);
        let pgc = vts[pgc..pgc + PGC_CELLS + 2 * 24].to_vec();
        (vts, pgc)
    };
    let german = [0, 0, 0x8002_0000];
    let english = [0x8000_0000, 0x8001_0000, 0];
    let (mut vts, first) = build([(0, 99), (100, 999)], [0x8000, 0], german);
    let (_, second) = build(second_cells, [0, 0x8100], english);
    let pgcs = build_pgcit(&[first, second]);
    vts[PGCIT..PGCIT + pgcs.len()].copy_from_slice(&pgcs);
    scan_disc(&build_vmg(&[(1, 1, 1), (1, 1, 2)]), &vts)
}

// They play the same video, which stores the tracks of both.
#[test]
fn versions_of_a_title_list_each_others_tracks_last() {
    let titles = two_versions([(1000, 1099), (100, 999)]);
    assert_eq!(titles.len(), 2);
    let german = [
        (0xBD80, "deu"),
        (0xBD81, "eng"),
        (0x22, "und"),
        (0x20, "deu"),
        (0x21, "eng"),
    ];
    assert_eq!(tracks(&titles[0]), german);
    let english = [
        (0xBD81, "eng"),
        (0xBD80, "deu"),
        (0x20, "deu"),
        (0x21, "eng"),
        (0x22, "und"),
    ];
    assert_eq!(tracks(&titles[1]), english);
    assert_eq!(titles[0].selection_evidence.unlisted, [0x20, 0x21, 0xBD81]);
    assert_eq!(titles[1].selection_evidence.unlisted, [0x22, 0xBD80]);
}

#[test]
fn titles_with_their_own_video_list_only_their_own_tracks() {
    let titles = two_versions([(0, 99), (1000, 1899)]);
    assert_eq!(tracks(&titles[0]), [(0xBD80, "deu"), (0x22, "und")]);
}

fn title(number: u8, pgcs: usize, cells: &[Cell]) -> ifo::DvdTitle {
    let pgc = build_pgc([0; 4], cells, &[]);
    ifo::DvdTitle {
        vts_title_num: number,
        pgcs,
        ..ifo::parse_pgc(&pgc, 0, 1).expect("a PGC")
    }
}

fn title_set(number: u8, titles: Vec<ifo::DvdTitle>) -> ifo::DvdTitleSet {
    ifo::DvdTitleSet {
        vts_number: number,
        vob_start_sector: 0,
        video: ifo::DvdVideoAttr {
            codec: Codec::Mpeg2,
            resolution: Resolution::R480i,
            aspect: ifo::DvdAspect::R16x9,
            standard: ifo::TvSystem::Ntsc,
        },
        audio_streams: Vec::new(),
        subtitle_streams: Vec::new(),
        titles,
    }
}

// A track from another version brings its extension stream. A title that marks no audio at all plays
// each stream by its place, and takes none from another version.
#[test]
fn another_versions_audio_comes_with_its_extension() {
    let stream = |b0: u8| ifo::parse_audio_attr(&[b0, 0x05, b'e', b'n', 0, 0, 0, 0], 0);
    let streams = [stream(AC3_6CH.0), stream(MP2_EXT_6CH.0)];
    let mut set = title_set(1, Vec::new());
    set.audio_streams = streams.map(|s| s.expect("8 bytes")).to_vec();
    let playing = |ast_ctl| ifo::DvdTitle {
        ast_ctl,
        ..title(1, 1, &[])
    };
    let twin = playing([0, 0x8300, 0, 0, 0, 0, 0, 0]);
    for (own, want, unlisted) in [
        (0x8000, [0xBD80, 0xC3, 0xD3], &[0xC3, 0xD3][..]),
        (0, [0xBD80, 0xC1, 0xD1], &[]),
    ] {
        let own = playing([own, 0, 0, 0, 0, 0, 0, 0]);
        let (tracks, borrowed) = title_audio_streams(&set, &own, 1, &[&twin]);
        let pids = tracks.iter().filter_map(|s| match s {
            Stream::Audio(a) => Some(a.pid),
            _ => None,
        });
        assert_eq!(pids.collect::<Vec<_>>(), want);
        assert_eq!(borrowed, unlisted);
    }
}

// A recap or credits of half a title or less do not make two episodes versions of each other.
#[test]
fn only_titles_that_share_over_half_their_sectors_are_versions() {
    // Of 200 sectors each, `shared` are the same cell.
    for (shared, twins) in [(80, 0), (100, 0), (102, 1)] {
        let episode = |number: u8, rest: u32| {
            let cell = |first: u32, last: u32| (0, [0; 4], first, last);
            let cells = [cell(0, shared - 1), cell(rest, rest + 199 - shared)];
            title(number, 1, &cells)
        };
        let set = title_set(1, vec![episode(1, 1000), episode(2, 5000)]);
        assert_eq!(version_twins(&set, 0).len(), twins, "{shared}");
    }
}

// ── Extents ─────────────────────────────────────────────────────────────────

// A cell's sectors count from the title VOBs, and those from the IFO: neither from the menu VOBs
// nor from the start of the disc.
#[test]
fn extents_are_the_cells_on_the_disc() {
    for (vobs, cells, want) in [
        (1000, &[(10, 109)][..], &[(1010, 100)][..]),
        (3640, &[(0, 99)], &[(3640, 100)]),
        (700, &[(33, 132)], &[(733, 100)]),
        (500, &[(0, 99), (200, 299)], &[(500, 100), (700, 100)]),
    ] {
        let vts = build_vts(vobs, 0x00, &[], &[], cells, false);
        let mut vts = with_ptt(vts, &[&[(1, 1)]]);
        put32(&mut vts, 0xC0, 44); // the menu VOBs
        let t = scan_vts(&vts, 1);
        let want: Vec<_> = want.iter().map(|&(at, n)| (IFO_LBA + at, n)).collect();
        assert_eq!(spans(&t.extents), want);
        assert_eq!(t.size_bytes, want.len() as u64 * 100 * 2048);
        // The content is these sectors, in the order they play.
        let segments: Vec<_> = (t.selection_evidence.segments.iter())
            .map(|s| (s.unit.as_str(), s.start, s.end))
            .collect();
        let want: Vec<_> = (want.iter())
            .map(|&(at, n)| ("", u64::from(at), u64::from(at + n)))
            .collect();
        assert_eq!(segments, want);
        assert_eq!(t.content_format, ContentFormat::DvdPs);
    }
}

#[test]
fn a_size_saturates() {
    let e = extent(0, u32::MAX);
    assert_eq!(extents_bytes(&vec![e; (1 << 21) + 2]), u64::MAX);
}

// The roster compares both, so that they have to saturate alike.
#[test]
fn a_cell_range_is_its_extent_also_past_the_last_sector() {
    let max = u64::from(u32::MAX);
    assert_eq!(cell_range(1000, 10, 109), (1010, 1110));
    assert_eq!(cell_range(u32::MAX - 5, 10, 20), (max, max + 11));
    assert_eq!(cell_range(0, 0, u32::MAX), (0, max));
    let e = cell_extent(u32::MAX - 5, 10, 20);
    assert_eq!((e.start_lba, e.sector_count), (u32::MAX, 11));
}

// ── Interleaved units ───────────────────────────────────────────────────────

const LAST_UNIT: u32 = 0xFFFF_FFFF;

// Puts a navigation pack at `lba`, whose unit ends `end` sectors on; the next starts `next` on.
fn nav_pack(disc: &mut MemDisc, lba: u32, end: u32, next: u32) {
    let mut s = [0; SECTOR_BYTES];
    s[..4].copy_from_slice(&[0, 0, 1, 0xBA]);
    s[0x400..0x404].copy_from_slice(&[0, 0, 1, 0xBF]);
    s[0x406] = 0x01;
    put32(&mut s, DSI_ILVU_EA, end);
    put32(&mut s, DSI_NEXT_ILVU_SA, next);
    disc.put_bytes(lba, &s);
}

fn packs(packs: &[(u32, u32, u32)]) -> MemDisc {
    let mut disc = MemDisc::new();
    for &(lba, end, next) in packs {
        nav_pack(&mut disc, lba, end, next);
    }
    disc
}

// Units 100-109, 130-134 and 150-159.
fn three_units() -> MemDisc {
    packs(&[(100, 9, 30), (130, 4, 20), (150, 9, LAST_UNIT)])
}

// The units of the cell from `first` to `last`, when the scan may still read `room` of them.
fn walk(
    reader: &mut dyn SectorRead,
    vobs: u32,
    (first_sector, last_sector): (u32, u32),
    mut room: usize,
) -> Result<Option<Vec<(u32, u32)>>> {
    let cell = ifo::DvdCell {
        first_sector,
        last_sector,
        last_vobu: 0,
        category: 0x04,
        duration_secs: 0.0,
    };
    let units = walk_units(reader, vobs, &cell, &mut room)?;
    Ok(units.map(|units| spans(&units)))
}

#[test]
fn an_interleaved_cell_has_the_units_its_packs_chain() {
    let chain = |last| [(1100, 9, 30), (1130, 4, 20), (1150, 9, last)];
    let units = [(1100, 10), (1130, 5), (1150, 10)];
    for (units_on_disc, vobs, cell, want) in [
        // The ways to say that a unit is the last.
        (&chain(LAST_UNIT)[..], 1000, (100, 159), Some(&units[..])),
        (&chain(0x7FFF_FFFF), 1000, (100, 159), Some(&units)),
        (&chain(0), 1000, (100, 159), Some(&units)),
        // A unit ends with the cell, and before the next unit.
        (&[(100, 50, LAST_UNIT)], 0, (100, 120), Some(&[(100, 21)])),
        (
            &[(100, 9, 1), (101, 9, LAST_UNIT)],
            0,
            (100, 159),
            Some(&[(100, 1), (101, 10)]),
        ),
        // No pack, one that gives no end, and a unit of every sector there can be, which has no
        // u32 count.
        (&[], 0, (500, 600), None),
        (&[(100, 9, 30), (130, 0, LAST_UNIT)], 0, (100, 159), None),
        (&[(0, u32::MAX, LAST_UNIT)], 0, (0, u32::MAX), None),
    ] {
        let got = walk(&mut packs(units_on_disc), vobs, cell, usize::MAX).expect("no fault");
        assert_eq!(got.as_deref(), want, "{units_on_disc:x?}");
    }
}

#[test]
fn a_unit_walk_stops_when_the_scan_has_no_room() {
    let got = walk(&mut three_units(), 0, (100, 159), 2).expect("no fault");
    assert_eq!(got, None);
}

// The cell's whole range is the answer to a damaged chain. After a Stop or on a dead bus it would
// put another program's units into the title.
#[test]
fn a_fault_in_a_unit_walk_ends_it_or_is_damage() {
    for (fault, ends) in [
        (Fault::Ended, true),
        (Fault::Sector, false),
        (Fault::NoAnswer, false),
    ] {
        let mut drive = FaultyDisc::new(three_units(), &[130], fault, 0);
        match walk(&mut drive, 0, (100, 159), usize::MAX) {
            Err(e) => assert!(ends && e.ends(&drive), "{e}"),
            Ok(units) => assert!(!ends && units.is_none(), "{units:?}"),
        }
        assert_eq!(drive.reads, [100, 130], "no read after the fault");
    }
}

// Reads the disc, but nothing from sector 130 on: such a read leaves the buffer as it was.
struct ShortReader(MemDisc);

impl SectorRead for ShortReader {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> std::io::Result<usize> {
        if lba >= 130 {
            return Ok(0);
        }
        self.0.read_sectors(lba, buf, retry)
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }
}

// The pack before is still in the buffer and must not be taken for the next one.
#[test]
fn a_short_read_in_a_unit_walk_is_damage() {
    let got = walk(&mut ShortReader(three_units()), 0, (100, 159), usize::MAX);
    assert_eq!(got.expect("no fault"), None);
}

// ── Chapters ────────────────────────────────────────────────────────────────

// `bcd` seconds.
fn secs(bcd: u8) -> [u8; 4] {
    [0, 0, bcd, 0]
}

// Scans a title of these cells and programs, and with `parts` a part table. Its chapters are named
// one, two and so on in the text data.
fn scan_cells(
    time: [u8; 4],
    cells: &[Cell],
    programs: &[u8],
    parts: &[(u16, u16)],
    chapters: u16,
) -> DiscTitle {
    let mut vts = build_vts_ifo(1000, &[build_pgc(time, cells, programs)]);
    if !parts.is_empty() {
        vts = with_ptt(vts, &[parts]);
    }
    let mut items: Vec<(u8, &[u8])> = vec![(0x02, b"feature")];
    let names: [&[u8]; 4] = [b"one", b"two", b"three", b"four"];
    let names = names.iter().take(usize::from(chapters));
    items.extend(names.map(|&name| (0x04, name)));
    let vmg = build_vmg(&[(chapters, 1, 1)]);
    scan_disc(&with_txtdt(vmg, &build_txtdt_mg(0x11, &items)), &vts).remove(0)
}

fn chapters(title: &DiscTitle) -> Vec<(f64, &str)> {
    let chapters = title.chapters.iter();
    chapters.map(|c| (c.time_secs, c.name.as_str())).collect()
}

// Where the extents start, counted from the title VOBs.
fn starts(title: &DiscTitle) -> Vec<u32> {
    let extents = title.extents.iter();
    extents.map(|e| e.start_lba - IFO_LBA - 1000).collect()
}

const PROGRAM_MARKS: &[(f64, &str)] = &[(0.0, "1"), (10.0, "2"), (20.0, "3"), (30.0, "4")];

// Four programs of one cell and ten seconds each. Parts that cannot be placed leave a chapter per
// program, or those marks that stand, without a name.
#[test]
fn chapters_are_the_parts_of_the_title() {
    let cells = [0, 100, 200, 300].map(|at| (0, secs(0x10), at, at + 99));
    let all = &[0, 100, 200, 300][..];
    for (parts, count, time, kept, duration, want) in [
        (
            &[(1, 1), (1, 3)][..],
            2,
            0x00,
            all,
            40.0,
            &[(0.0, "one"), (20.0, "two")][..],
        ),
        // The title starts at its first part, also with a PGC time shorter than what is before it.
        (
            &[(1, 3), (1, 4)],
            2,
            0x00,
            &[200, 300],
            20.0,
            &[(0.0, "one"), (10.0, "two")],
        ),
        (
            &[(1, 3), (1, 4)],
            2,
            0x10,
            &[200, 300],
            20.0,
            &[(0.0, "one"), (10.0, "two")],
        ),
        // No part table: a name per program.
        (
            &[],
            4,
            0x00,
            all,
            40.0,
            &[(0.0, "one"), (10.0, "two"), (20.0, "three"), (30.0, "four")],
        ),
        // A part in another PGC, two on one program, a PGC that is not there.
        (&[(1, 1), (2, 1)], 2, 0x00, all, 40.0, &[(0.0, "1")]),
        (&[(1, 2), (1, 2)], 2, 0x00, all, 40.0, PROGRAM_MARKS),
        (&[(9, 1)], 1, 0x00, all, 40.0, PROGRAM_MARKS),
        // A later part at a program that is not there: the title still starts at its first.
        (&[(1, 1), (1, 9)], 2, 0x00, all, 40.0, PROGRAM_MARKS),
        (
            &[(1, 3), (1, 9)],
            2,
            0x00,
            &[200, 300],
            20.0,
            &[(0.0, "1"), (10.0, "2")],
        ),
        // Fewer parts than chapters.
        (&[(1, 1), (1, 2)], 4, 0x00, all, 40.0, PROGRAM_MARKS),
        (&[(1, 3), (1, 4)], 4, 0x00, all, 40.0, PROGRAM_MARKS),
        // No part table, and fewer names than programs: which ones they name is not known.
        (&[], 2, 0x00, all, 40.0, PROGRAM_MARKS),
    ] {
        let t = scan_cells(secs(time), &cells, &[1, 2, 3, 4], parts, count);
        let case = format!("{parts:?} of {count}, {time:x}");
        assert_eq!(chapters(&t), want, "{case}");
        assert_eq!(starts(&t), kept, "{case}");
        assert_eq!(t.duration_secs, duration, "{case}");
    }
}

// A title cannot start past its last cell: it keeps them all, and its chapter is at the end.
#[test]
fn a_first_part_past_the_last_cell_cuts_nothing() {
    let cells = [0, 100, 200, 300].map(|at| (0, secs(0x10), at, at + 99));
    let t = scan_cells(secs(0), &cells, &[1, 2, 3, 9], &[(1, 4)], 1);
    assert_eq!(starts(&t), [0, 100, 200, 300]);
    assert_eq!(t.duration_secs, 40.0);
    assert_eq!(chapters(&t), [(40.0, "one")]);
}

#[test]
fn a_chapter_without_a_name_keeps_its_number() {
    let cells = [0, 100].map(|at| (0, secs(0x10), at, at + 99));
    let vts = build_vts_ifo(1000, &[build_pgc(secs(0), &cells, &[1, 2])]);
    let text = build_txtdt_mg(0x11, &[(0x02, b"feature"), (0x04, b""), (0x04, b"two")]);
    let titles = scan_disc(&with_txtdt(build_vmg(&[(2, 1, 1)]), &text), &vts);
    assert_eq!(chapters(&titles[0]), [(0.0, "1"), (10.0, "two")]);
}

// Other angles are not read and take no time, wherever they are. Of the chapters that start in
// those at the head one stays, with the name of the last.
#[test]
fn other_angles_are_left_out_of_a_title() {
    let other = |first: u32| (0x90, secs(0x05), first, first + 9);
    let cell = |category, bcd, first: u32| (category, secs(bcd), first, first + 99);
    let head = [other(0), other(10), cell(0, 0x20, 100), cell(0, 0x20, 300)];
    let one_other = [other(0), cell(0, 0x59, 100), cell(0, 0x59, 300)];
    let block = [
        cell(0x00, 0x20, 0),
        cell(0x50, 0x10, 100),
        cell(0x90, 0x10, 200),
        cell(0xD0, 0x10, 300),
        cell(0x00, 0x20, 400),
    ];
    let parts = &[(1, 1), (1, 2), (1, 3), (1, 4)][..];
    for (time, cells, programs, parts, kept, duration, want) in [
        (
            0x00,
            &head[..],
            &[1, 2, 3, 4][..],
            parts,
            &[100, 300][..],
            40.0,
            [(0.0, "three"), (20.0, "four")],
        ),
        // Without names the one that stays is number 1. The part list is too short to name any.
        (
            0x00,
            &head,
            &[1, 2, 3, 4],
            &[(1, 1)],
            &[100, 300],
            40.0,
            [(0.0, "1"), (20.0, "2")],
        ),
        // The PGC's own time has not counted them.
        (
            0x40,
            &head,
            &[3, 4],
            &[],
            &[100, 300],
            40.0,
            [(0.0, "one"), (20.0, "two")],
        ),
        (
            0x00,
            &one_other,
            &[1, 3],
            &[],
            &[100, 300],
            118.0,
            [(0.0, "one"), (59.0, "two")],
        ),
        (
            0x00,
            &block,
            &[1, 5],
            &[],
            &[0, 100, 400],
            50.0,
            [(0.0, "one"), (30.0, "two")],
        ),
    ] {
        let count = programs.len() as u16;
        let t = scan_cells(secs(time), cells, programs, parts, count);
        assert_eq!(starts(&t), kept, "{cells:x?}");
        assert_eq!(t.duration_secs, duration, "{cells:x?}");
        assert_eq!(chapters(&t), want, "{cells:x?}");
    }

    // Marked so, every cell is damage: the title keeps them all.
    let cells = [(0x90, secs(0x10), 0, 99), (0xD0, secs(0x10), 200, 299)];
    let t = scan_cells(secs(0), &cells, &[1, 2], &[], 2);
    assert_eq!(starts(&t), [0, 200]);
    assert_eq!(t.size_bytes, 200 * 2048);
    assert_eq!(t.duration_secs, 20.0);
}

// ── Title sets, their copies and the first title ────────────────────────────

// A title set of one title, `vobs` sectors after its IFO.
fn one_title(vobs: u32) -> Vec<u8> {
    build_vts(vobs, 0x00, &[], &[], &[(0, 9)], false)
}

// A First-Play program of one command, which jumps to title `title`.
fn with_first_play(mut vmg: Vec<u8>, title: u8) -> Vec<u8> {
    const PGC: usize = 0x200;
    put32(&mut vmg, 0x84, PGC as u32);
    put16(&mut vmg, PGC + 0xE4, 0x100);
    put16(&mut vmg, PGC + 0x100, 1);
    vmg[PGC + 0x108..PGC + 0x110].copy_from_slice(&[0x30, 0x02, 0, 0, 0, title, 0, 0]);
    vmg
}

// Titles are numbered through all title sets. The one that plays first is found by title set and
// number in it: both sets have a title 1.
#[test]
fn titles_are_numbered_over_the_title_sets() {
    let vmg = build_vmg(&[(1, 1, 1), (1, 2, 1)]);
    for (vmg, first) in [
        (vmg.clone(), None),
        (with_first_play(vmg.clone(), 1), Some(1)),
        (with_first_play(vmg, 2), Some(2)),
    ] {
        let (titles, first_play, _) = scan_files(&[
            ("VIDEO_TS.IFO", &vmg),
            ("VTS_01_0.IFO", &one_title(100)),
            ("VTS_02_0.IFO", &one_title(200)),
        ]);
        let got: Vec<_> = (titles.iter())
            .map(|t| (t.playlist_id, &*t.playlist, t.extents[0].start_lba))
            .collect();
        let want = [
            (1, "VTS_01_1.VOB", IFO_LBA + 100),
            (2, "VTS_02_2.VOB", file_lba(2) + 200),
        ];
        assert_eq!(got, want);
        assert_eq!(first_play, first);
    }
}

#[test]
fn the_first_title_can_be_one_that_only_the_bup_lists() {
    let vmg = build_vmg(&[(1, 1, 1), (1, 2, 1), (1, 0, 0)]);
    let bup = build_vmg(&[(1, 1, 1), (1, 2, 1), (1, 3, 1)]);
    for (vmg, bup, first) in [
        (
            with_first_play(vmg.clone(), 3),
            with_first_play(bup.clone(), 3),
            3,
        ),
        // A BUP without a First-Play program leaves that of the IFO.
        (with_first_play(vmg, 2), bup, 2),
    ] {
        let (titles, first_play, _) = scan_files(&[
            ("VIDEO_TS.IFO", &vmg),
            ("VIDEO_TS.BUP", &bup),
            ("VTS_01_0.IFO", &one_title(100)),
            ("VTS_02_0.IFO", &one_title(200)),
            ("VTS_03_0.IFO", &one_title(300)),
        ]);
        assert_eq!(titles.len(), 3);
        assert_eq!(first_play, Some(first));
    }
}

// A title without cells has nothing to read, so it is not the film.
#[test]
fn a_first_title_without_cells_names_no_film() {
    let vmg = with_first_play(build_vmg(&[(1, 1, 1)]), 1);
    let first_play = |cells: &[(u32, u32)]| {
        let vts = build_vts(100, 0x00, &[], &[], cells, false);
        let files: [(&str, &[u8]); 2] = [("VIDEO_TS.IFO", &vmg), ("VTS_01_0.IFO", &vts)];
        let (mut disc, udf) = video_ts_disc(&files);
        let scan = crate::scan(&mut disc, &udf).expect("scan");
        assert_eq!(scan.titles.len(), 1);
        scan.first_play
    };
    assert_eq!(first_play(&[(0, 9)]), Some(1));
    assert_eq!(first_play(&[]), None);
}

// The cells stay where the IFO is when its copy is read. With neither there are no titles, which is
// no error.
#[test]
fn a_bad_ifo_gives_way_to_its_bup() {
    let (vmg, vts) = (build_vmg(&[(1, 1, 1)]), one_title(1000));
    let (empty, garbage) = (build_vmg(&[]), vec![0x55; 4096]);
    for (vmg_ifo, vts_ifo, vmg_bup, vts_bup, found) in [
        (&vmg, &vts, &garbage, &garbage, true),
        (&garbage, &garbage, &vmg, &vts, true),
        (&empty, &vts, &vmg, &garbage, true),
        (&garbage, &garbage, &garbage, &garbage, false),
    ] {
        let (titles, ..) = scan_files(&[
            ("VIDEO_TS.IFO", vmg_ifo),
            ("VTS_01_0.IFO", vts_ifo),
            ("VIDEO_TS.BUP", vmg_bup),
            ("VTS_01_0.BUP", vts_bup),
        ]);
        let got: Vec<_> = titles.iter().map(|t| t.extents[0].start_lba).collect();
        assert_eq!(got, vec![IFO_LBA + 1000; usize::from(found)]);
    }
    assert!(scan_files(&[]).0.is_empty(), "no files");
}

// A Stop in the VMG or in the second title set: an error, and not a disc with fewer titles.
#[test]
fn a_stop_in_an_ifo_ends_the_scan() {
    for file in [0, 2] {
        let (disc, udf) = video_ts_disc(&[
            ("VIDEO_TS.IFO", &build_vmg(&[(1, 1, 1), (1, 2, 1)])),
            ("VTS_01_0.IFO", &one_title(100)),
            ("VTS_02_0.IFO", &one_title(200)),
        ]);
        let mut drive = FaultyDisc::new(disc, &[file_lba(file)], Fault::Ended, 0);
        let r = scan_dvd_titles(&mut drive, &udf);
        assert!(matches!(&r, Err(e) if e.ends(&drive)), "{r:?}");
    }
}

// Each of these needs VIDEO_TS.BUP, which might list titles that the IFO does not.
#[test]
fn a_stop_in_the_bup_of_the_vmg_ends_the_scan() {
    for (case, vmg) in [
        ("a bad IFO", vec![0x55; 4096]),
        ("no title", build_vmg(&[])),
        ("a title lost", build_vmg(&[(1, 1, 1), (1, 0, 2)])),
    ] {
        let (disc, udf) = video_ts_disc(&[
            ("VIDEO_TS.IFO", &vmg),
            ("VIDEO_TS.BUP", &build_vmg(&[(1, 1, 1)])),
            ("VTS_01_0.IFO", &one_title(100)),
        ]);
        let mut drive = FaultyDisc::new(disc, &[file_lba(1)], Fault::Ended, 0);
        let r = scan_dvd_titles(&mut drive, &udf);
        assert!(matches!(&r, Err(e) if e.ends(&drive)), "{case}: {r:?}");
    }
}

// The mask has a set bit for each region where the disc does not play.
#[test]
fn the_region_is_that_of_the_vmg() {
    for (mask, want) in [
        (0x00, DiscRegion::Free),
        (0xFE, DiscRegion::Dvd(vec![1])),
        (0xFD, DiscRegion::Dvd(vec![2])),
        (0xF2, DiscRegion::Dvd(vec![1, 3, 4])),
        (0x01, DiscRegion::Dvd(vec![2, 3, 4, 5, 6, 7, 8])),
        (0xFF, DiscRegion::Dvd(vec![])),
    ] {
        let mut vmg = build_vmg(&[(1, 1, 1)]);
        vmg[0x23] = mask;
        let files: [(&str, &[u8]); 2] = [("VIDEO_TS.IFO", &vmg), ("VTS_01_0.IFO", &one_title(0))];
        assert_eq!(scan_files(&files).2, want, "{mask:#04x}");
    }
}

// A rip scans its disc more than once.
#[test]
fn titles_of_several_pgcs_are_warned_of_once_per_disc() {
    let warn = |vmg: &[u8], title_sets| {
        let info = ifo::DvdInfo {
            title_sets,
            chapter_names: Default::default(),
            region_mask: 0,
            title_playback: Default::default(),
            complete: true,
            bup_vmg: None,
        };
        let scans = || (0..3).for_each(|_| warn_multi_pgc_titles(vmg, &info));
        capture(scans).1
    };
    let events = warn(
        b"titles_of_several_pgcs",
        vec![
            title_set(3, vec![title(1, 8, &[])]),
            title_set(4, vec![title(1, 5, &[]), title(2, 1, &[])]),
            title_set(11, vec![title(1, 1, &[])]),
        ],
    );
    let mut warned = events.iter().filter(|e| e.level == tracing::Level::WARN);
    assert_eq!(
        warned.next().and_then(|e| e.field("titles")),
        Some("VTS 3 title 1 (8 PGCs), VTS 4 title 1 (5 PGCs)")
    );
    assert_eq!(warned.count(), 0, "{events:?}");
    let events = warn(b"no split", vec![title_set(1, vec![title(1, 1, &[])])]);
    assert!(events.is_empty(), "{events:?}");
}

// ── The episode roster ──────────────────────────────────────────────────────

// A disc has a roster when one title, the play-all, is made of others. Whatever the scan lost or
// cannot follow could be a longer play-all, and then there is none.

const HALF_MINUTE: [u8; 4] = [0, 0, 0x30, 0x40];
// A PGC's next PGC, its playback mode, and its first cell's category and command number. Each is
// written as 16 bits, of which the category and the mode are the high byte.
const NEXT_PGC: usize = 0x9C;
const MODE: usize = 0xA2;
const CATEGORY: usize = PGC_CELLS;
const CELL_COMMAND: usize = PGC_CELLS + 2;

// Writes `value` at byte `at` of PGC `pgc`, from 1.
fn poke(vts: &mut [u8], pgc: usize, at: usize, value: u16) {
    let pgc = pgc_at(vts, pgc - 1);
    put16(vts, pgc + at, value);
}

// Title set 1, whose title n is PGC n and plays these cells.
fn programs(cells: &[&[(u32, u32)]]) -> Vec<u8> {
    let pgc = |cells: &&[(u32, u32)]| {
        let cells = cells.iter().map(|&(a, b)| (0, HALF_MINUTE, a, b));
        build_pgc(HALF_MINUTE, &cells.collect::<Vec<Cell>>(), &[1])
    };
    let pgcs: Vec<_> = cells.iter().map(pgc).collect();
    with_parts(build_vts_ifo(100, &pgcs), 1, &[(1, 1)])
}

// Gives title `title` of [`programs`] other parts.
fn with_parts(vts: Vec<u8>, title: usize, parts: &[(u16, u16)]) -> Vec<u8> {
    let own: Vec<_> = (1..=be16(&vts, PGCIT)).map(|n| [(n, 1)]).collect();
    let mut lists: Vec<&[(u16, u16)]> = own.iter().map(|part| &part[..]).collect();
    lists[title - 1] = parts;
    with_ptt(vts, &lists)
}

// Two language versions of each of three programs, their play-all and another title.
fn alternates() -> Vec<u8> {
    programs(&[
        &[(100, 129)],
        &[(100, 129)],
        &[(200, 239)],
        &[(200, 239)],
        &[(300, 319)],
        &[(300, 319)],
        &[(200, 239), (100, 129), (300, 319)],
        &[(900, 939)],
    ])
}

// A VMG of title set 1's first `n` titles.
fn vmg_of(n: u8) -> Vec<u8> {
    build_vmg(&(1..=n).map(|title| (1, 1, title)).collect::<Vec<_>>())
}

// How many titles there are, which of them, from 1, have no content segments, and whether the disc
// has a roster, which every title then knows.
fn verdict(titles: &[DiscTitle]) -> (usize, Vec<usize>, bool) {
    let unknown = |t: &&DiscTitle| t.selection_evidence.episodes == EpisodeEvidence::Unknown;
    let without = titles.iter().filter(unknown).count();
    assert!(without == 0 || without == titles.len(), "{titles:?}");
    let no_segments = (1..).zip(titles);
    let no_segments = no_segments.filter(|(_, t)| t.selection_evidence.segments.is_empty());
    let no_segments = no_segments.map(|(n, _)| n).collect();
    (titles.len(), no_segments, without == 0)
}

#[test]
fn a_play_all_orders_its_programs_and_their_versions() {
    let titles = scan_disc(&vmg_of(8), &alternates());
    assert_eq!(verdict(&titles), (8, vec![], true));
    let order = [1, 1, 0, 0, 2, 2].map(Some).into_iter().chain([None; 2]);
    for (title, ordinal) in titles.iter().zip(order) {
        let want = EpisodeEvidence::Authored {
            roster: "dvd-playall-partition-v1:7".into(),
            title_count: 8,
            ordinal,
        };
        assert_eq!(title.selection_evidence.episodes, want);
    }
}

// A play-all that does not play just its cells, once and in order, or that may not.
#[test]
fn a_title_that_cannot_be_followed_holds_the_roster() {
    let poked = |title, at, value| {
        let mut vts = alternates();
        poke(&mut vts, title, at, value);
        vts
    };
    let put = |at, value| {
        let mut vts = alternates();
        put32(&mut vts, at, value);
        vts
    };
    for (case, vts, titles, no_segments) in [
        ("random order", poked(7, MODE, 0x0100), 8, vec![7]),
        ("a next PGC", poked(7, NEXT_PGC, 8), 8, vec![7]),
        (
            "two PGCs",
            with_parts(alternates(), 7, &[(7, 1), (8, 1)]),
            8,
            vec![7],
        ),
        // Its second cell is interleaved, without the packs to follow.
        ("units", poked(7, CATEGORY + 24, 0x0400), 8, vec![7]),
        // The PGC of each title is then a guess, as it is for a part in a PGC that is not there.
        (
            "no part table",
            put(0xC8, 0),
            8,
            (1..=8).collect::<Vec<_>>(),
        ),
        (
            "a part nowhere",
            with_parts(alternates(), 8, &[(99, 1)]),
            8,
            vec![8],
        ),
        // The part table's last byte is past the IFO, and title 8 has its last parts.
        ("parts cut", put(PTT_SRPT + 4, 0x00FF_FFFF), 8, vec![8]),
        ("a PGC nowhere", put(PGCIT + 12 + 7 * 8, 0x8000), 7, vec![]),
    ] {
        let scanned = scan_disc(&vmg_of(8), &vts);
        assert_eq!(verdict(&scanned), (titles, no_segments, false), "{case}");
        assert_eq!(scanned[6].extents.len(), 3, "{case}: its cells are read");
    }
}

// The playback type of the play-all, or of the title after it: not one sequential PGC, or with
// buttons that jump.
#[test]
fn a_playback_type_can_hold_the_roster() {
    for (title, flags) in [(7, 0x40), (7, 0x08), (8, 0x08)] {
        let mut vmg = vmg_of(8);
        vmg[SECTOR_BYTES + 8 + (title - 1) * 12] = flags;
        let titles = scan_disc(&vmg, &alternates());
        assert_eq!(verdict(&titles), (8, vec![title], false), "{flags:#x}");
    }
}

#[test]
fn a_lost_title_holds_the_roster() {
    let eight = || (1..=8).map(|title| (1, 1, title));
    // One past the PGC table, one without a number.
    for lost in [(1, 1, 9), (1, 1, 0)] {
        let vmg = build_vmg(&eight().chain([lost]).collect::<Vec<_>>());
        let titles = scan_disc(&vmg, &alternates());
        assert_eq!(verdict(&titles), (8, vec![], false), "{lost:?}");
    }
    // One in a title set of which neither copy can be used.
    let (titles, ..) = scan_files(&[
        (
            "VIDEO_TS.IFO",
            &build_vmg(&eight().chain([(1, 2, 1)]).collect::<Vec<_>>()),
        ),
        ("VTS_01_0.IFO", &alternates()),
        ("VTS_02_0.IFO", &[0x55; 4096]),
        ("VTS_02_0.BUP", &[0x55; 4096]),
    ]);
    assert_eq!(verdict(&titles), (8, vec![], false));
}

// What is left of a play-all that is cut would prove a shorter roster.
#[test]
fn a_cut_cell_table_holds_the_roster() {
    let mut vts = programs(&[
        &[(100, 129)],
        &[(200, 239)],
        &[(300, 319)],
        &[(100, 129), (200, 239), (300, 319)],
    ]);
    let whole = scan_disc(&vmg_of(4), &vts);
    assert_eq!(verdict(&whole), (4, vec![], true));
    vts.truncate(pgc_at(&vts, 3) + PGC_CELLS + 2 * 24 + 10);
    let cut = scan_disc(&vmg_of(4), &vts);
    assert_eq!(verdict(&cut), (4, vec![4], false));
    assert_eq!(cut[3].extents.len(), 2, "the leading cells are kept");

    // The title after the play-all: its length is unknown, and the scan says it is not complete.
    let mut vts = alternates();
    vts.truncate(pgc_at(&vts, 7) + PGC_CELLS + 10);
    let (titles, events) = capture(|| scan_disc(&vmg_of(8), &vts));
    assert_eq!(verdict(&titles), (8, vec![8], false));
    let why = (events.iter())
        .find(|e| e.field("producer") == Some("dvd-playall-partition-v1"))
        .expect("the partition says why it proved nothing");
    assert_eq!(why.field("complete"), Some("false"));
}

// A cell that ends before it starts lost what it had, which could be longer than the play-all.
#[test]
fn an_inverted_cell_holds_the_roster() {
    for (first, want) in [
        ((1000, 1009), (4, vec![], true)),
        ((1000, 1999), (4, vec![], false)),
        ((1000, 5), (4, vec![1], false)),
    ] {
        let vts = programs(&[
            &[first],
            &[(100, 129)],
            &[(200, 239)],
            &[(100, 129), (200, 239)],
        ]);
        assert_eq!(verdict(&scan_disc(&vmg_of(4), &vts)), want, "{first:?}");
    }
}

// ── What commands do to the roster ──────────────────────────────────────────

type Command = [u8; 8];

const LINK_PGCN_8: Command = [0x20, 0x04, 0, 0, 0, 0, 0, 8];
const JUMP_TT_8: Command = [0x30, 0x02, 0, 0, 0, 8, 0, 0];
const CALL_MENU: Command = [0x30, 0x08, 0, 0, 1, 0x83, 0, 0];
const EXIT: Command = [0x30, 0x01, 0, 0, 0, 0, 0, 0];
const SET_GPRM: Command = [0x71, 0x00, 0, 1, 0, 5, 0, 0];
// `if gprm0 != 1 goto 3`.
const GOTO_3_UNLESS_1: Command = [0x00, 0xB1, 0, 0, 0, 1, 0, 3];
// When the timer of 300 seconds runs out, PGC 8 plays.
const TIMER: Command = [0x52, 0x00, 0x01, 0x2C, 0, 0, 0, 8];

// A link of kind `kind`.
fn link(kind: u8, to: u8) -> Command {
    [0x20, kind, 0, 0, 0, 0, 0, to]
}

// The same after `if gprm0 == n`.
fn link_if(n: u8, kind: u8, to: u8) -> Command {
    [0x20, 0xA0 | kind, 0, 0, 0, n, 0, to]
}

// To the start of the cell (1) or program (5), or to another PGC.
const TOP: u8 = 1;
const PTTN: u8 = 5;
const PGN: u8 = 6;
const CN: u8 = 7;

// Gives PGC `pgc` these pre, post and cell commands; its cell i runs cell command i.
fn with_commands(vts: &mut [u8], pgc: usize, commands: [&[Command]; 3]) {
    const TABLE: usize = 9000;
    let offset = TABLE - pgc_at(vts, pgc - 1);
    poke(vts, pgc, 0xE4, offset as u16);
    for (i, list) in commands.iter().enumerate() {
        put16(vts, TABLE + i * 2, list.len() as u16);
    }
    let all: Vec<Command> = commands.concat();
    let all = all.as_flattened();
    put16(vts, TABLE + 6, all.len() as u16 + 7);
    vts[TABLE + 8..TABLE + 8 + all.len()].copy_from_slice(all);
    for i in 0..commands[2].len() {
        poke(vts, pgc, CELL_COMMAND + i * 24, i as u16 + 1);
    }
}

// [`alternates`], whose play-all has these commands.
fn play_all_with(commands: [&[Command]; 3]) -> (usize, Vec<usize>, bool) {
    let mut vts = alternates();
    with_commands(&mut vts, 7, commands);
    verdict(&scan_disc(&vmg_of(8), &vts))
}

#[test]
fn a_play_all_that_goes_elsewhere_has_no_roster() {
    let pre = |command| [vec![command], vec![], vec![]];
    let post = |command| [vec![], vec![command], vec![]];
    let cell = |command| [vec![], vec![], vec![command]];
    for commands in [
        pre(JUMP_TT_8),
        pre(CALL_MENU),
        pre(LINK_PGCN_8),
        pre(TIMER),
        pre(link(TOP, 13)),                  // the tail PGC
        pre(link(TOP, 12)),                  // the PGC above
        pre([0x30, 0x05, 0, 1, 0, 1, 0, 0]), // JumpVTS_PTT
        post(LINK_PGCN_8),
        post(JUMP_TT_8),
        post(TIMER),
        post(link(PGN, 1)),                   // plays its cells again
        post([0x71, 0x04, 0, 1, 0, 5, 0, 8]), // SetGPRM, then LinkPGCN 8
        cell(LINK_PGCN_8),
        cell(CALL_MENU),
        cell(TIMER),
        cell([0x80, 0, 0, 0, 0, 0, 0, 0]), // a type this does not read
        cell(link(PGN, 1)),                // cells repeat or are skipped
        // Without a condition, only program 1 and cell 1 are the start. Where part 1 starts is not
        // looked up.
        pre(link(PGN, 2)),
        pre(link(CN, 2)),
        pre(link(TOP, 1)),
        pre(link(TOP, 5)),
        pre(link(PTTN, 1)),
        pre([0x71, 0x06, 0, 1, 0, 5, 0, 2]), // SetGPRM, then LinkPGN 2
        [
            vec![GOTO_3_UNLESS_1, SET_GPRM, link(PGN, 2)],
            vec![],
            vec![],
        ],
    ] {
        let verdict = play_all_with(commands.each_ref().map(Vec::as_slice));
        assert_eq!(verdict, (8, vec![7], false), "{commands:x?}");
    }
}

// `if gprm0 != n goto` the next rung, LinkPTTN n: how a title starts at the chosen chapter.
fn part_ladder(rungs: u8) -> Vec<Command> {
    let rung = |n: u8| [[0x00, 0xB1, 0, 0, 0, n, 0, 2 * n + 2], link(PTTN, n)];
    let mut commands = vec![SET_GPRM];
    commands.extend((1..=rungs).flat_map(rung));
    commands.push([0x00, 0x02, 0, 0, 0, 0, 0, 0]); // Break
    commands
}

// `if gprm0 == n LinkPGN n`, the other way, and a Break with a condition.
fn program_ladder(rungs: u8) -> Vec<Command> {
    let mut commands: Vec<_> = (1..=rungs).map(|n| link_if(n, PGN, n)).collect();
    commands.push([0x00, 0xA2, 0, 0, 0, 0, 0, 0]);
    commands
}

#[test]
fn a_play_all_that_stays_in_its_pgc_keeps_the_roster() {
    let no_link = [0x71, 0x01, 0, 1, 0, 5, 0, 0]; // SetGPRM, LinkNoLink
    let links = [link_if(1, CN, 2), link_if(2, TOP, 1), link_if(3, TOP, 5)];
    for commands in [
        // Setting registers, and ending the title for a menu or a stop.
        [&[SET_GPRM][..], &[SET_GPRM, CALL_MENU, EXIT], &[SET_GPRM]],
        [&part_ladder(20), &[CALL_MENU], &[]],
        [&program_ladder(31), &[CALL_MENU], &[]],
        [&links, &[CALL_MENU], &[]],
        [&[no_link], &[CALL_MENU], &[no_link]],
        [&[link(PGN, 1)], &[], &[]],
        [&[link(CN, 1)], &[], &[]],
        [&[GOTO_3_UNLESS_1, link(PGN, 2)], &[], &[]],
    ] {
        assert_eq!(play_all_with(commands), (8, vec![], true), "{commands:x?}");
    }

    // A command that no cell runs is never done.
    let mut vts = alternates();
    with_commands(&mut vts, 7, [&[], &[], &[LINK_PGCN_8]]);
    poke(&mut vts, 7, CELL_COMMAND, 0);
    let titles = scan_disc(&vmg_of(8), &vts);
    assert_eq!(verdict(&titles), (8, vec![], true));
}

// The ladder's links by part are not proven to stay when no table says what the parts are.
#[test]
fn a_part_ladder_without_a_part_table_has_no_roster() {
    let mut vts = alternates();
    with_commands(&mut vts, 7, [&part_ladder(2), &[], &[]]);
    put32(&mut vts, 0xC8, 0);
    let titles = scan_disc(&vmg_of(8), &vts);
    let all: Vec<usize> = (1..=8).collect();
    assert_eq!(verdict(&titles), (8, all, false));
}

// ── What an undescribed title can play ──────────────────────────────────────

// Two episodes of 100 sectors, three extras of 40, the play-all of these, and a title 7.
fn extras_and(seventh: (u32, u32)) -> Vec<u8> {
    programs(&[
        &[(1000, 1099)],
        &[(2000, 2099)],
        &[(400, 439)],
        &[(500, 539)],
        &[(600, 639)],
        &[(400, 439), (500, 539), (600, 639)],
        &[seventh],
    ])
}

// Title 7 is the play-all of the episodes, by parts, by a next PGC or by a command, and longer than
// that of the extras. It is measured by all that it plays and not by its first PGC.
#[test]
fn a_longer_play_all_that_is_not_described_holds_the_roster() {
    let short = scan_disc(&vmg_of(7), &extras_and((700, 709)));
    assert_eq!(verdict(&short), (7, vec![], true));

    let split = with_parts(extras_and((700, 709)), 7, &[(1, 1), (2, 1)]);
    let mut chained = extras_and((1000, 1099));
    poke(&mut chained, 7, NEXT_PGC, 2);
    let mut branching = extras_and((1000, 1099));
    with_commands(&mut branching, 7, [&[], &[link(4, 2)], &[]]);
    for (case, vts) in [
        ("split", split),
        ("chained", chained),
        ("branching", branching),
    ] {
        let titles = scan_disc(&vmg_of(7), &vts);
        assert_eq!(verdict(&titles), (7, vec![7], false), "{case}");
        assert_eq!(titles[6].extents.len(), 1, "{case}: its first PGC is read");
    }
}

// Title 7 is not one sequential PGC, but short. When its PGC is its own next one it has no end.
#[test]
fn a_title_that_loops_holds_the_roster() {
    let mut vmg = vmg_of(7);
    vmg[SECTOR_BYTES + 8 + 6 * 12] = 0x40;
    let mut vts = extras_and((700, 709));
    assert_eq!(verdict(&scan_disc(&vmg, &vts)), (7, vec![7], true));
    poke(&mut vts, 7, NEXT_PGC, 7);
    assert_eq!(verdict(&scan_disc(&vmg, &vts)), (7, vec![7], false));
}

// Four episodes, their play-all of two minutes, a logo as title 6, and a PGC 7 with no title.
fn logo_and(after: &[(u32, u32)]) -> Vec<u8> {
    let mut vts = programs(&[
        &[(1000, 1099)],
        &[(2000, 2099)],
        &[(3000, 3099)],
        &[(4000, 4099)],
        &[(1000, 1099), (2000, 2099), (3000, 3099), (4000, 4099)],
        &[(700, 709)],
        after,
    ]);
    poke(&mut vts, 5, 0x04, 0x0002);
    poke(&mut vts, 5, 0x06, 0x0040);
    vts
}

// Title 6 plays PGC 7 after its logo, as its next PGC or its second part. That holds the roster
// when it plays the roster's cells again, though the title's extents, the logo, do not.
#[test]
fn a_title_that_replays_an_episode_later_holds_the_roster() {
    let vmg = vmg_of(6);
    let check = |after: &[(u32, u32)], vobs: u32, roster: bool| {
        let mut alone = logo_and(after);
        put32(&mut alone, 0xC4, vobs);
        let titles = scan_disc(&vmg, &alone);
        assert_eq!(verdict(&titles), (6, vec![], true), "nothing plays PGC 7");
        let mut chained = alone.clone();
        poke(&mut chained, 6, NEXT_PGC, 7);
        let split = with_parts(alone, 6, &[(6, 1), (7, 1)]);
        for vts in [chained, split] {
            let titles = scan_disc(&vmg, &vts);
            assert_eq!(verdict(&titles), (6, vec![6], roster), "{after:?} {vobs}");
            assert_eq!(titles[5].extents.len(), 1, "its first PGC is read");
        }
        titles
    };
    check(&[(800, 809)], 100, true);
    check(&[(2000, 2099), (1000, 1099), (3000, 3099)], 100, false);

    // Episode 4 is past the last sector there can be: its extent and the range saturate alike.
    let titles = check(&[(4000, 4099)], u32::MAX - 3500 - IFO_LBA, false);
    assert_eq!(titles[2].extents[0].start_lba, u32::MAX - 500);
    assert_eq!(titles[3].extents[0].start_lba, u32::MAX);
}

// ── Interleaved cells in a scan ─────────────────────────────────────────────

// [`alternates`], with the cell 100-129 of titles 1, 2 and 7 interleaved: three units of five
// sectors. Also gives where the title VOBs are.
fn interleaved_alternates() -> (MemDisc, UdfFs, u32) {
    let mut vts = alternates();
    for (title, cell) in [(1, CATEGORY), (2, CATEGORY), (7, CATEGORY + 24)] {
        poke(&mut vts, title, cell, 0x0400);
    }
    let files: [(&str, &[u8]); 2] = [("VIDEO_TS.IFO", &vmg_of(8)), ("VTS_01_0.IFO", &vts)];
    let (mut disc, udf) = video_ts_disc(&files);
    let vobs = IFO_LBA + 100;
    for (at, next) in [(100, 10), (110, 10), (120, LAST_UNIT)] {
        nav_pack(&mut disc, vobs + at, 4, next);
    }
    (disc, udf, vobs)
}

#[test]
fn a_scan_follows_an_interleaved_cell_once() {
    let (disc, udf, vobs) = interleaved_alternates();
    let mut reader = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    let (titles, ..) = scan_dvd_titles(&mut reader, &udf).expect("scan");
    let units = [(vobs + 100, 5), (vobs + 110, 5), (vobs + 120, 5)];
    assert_eq!(spans(&titles[0].extents), units);
    assert_eq!(spans(&titles[1].extents), units);
    let reads = reader.reads.iter().filter(|&&lba| lba == vobs + 100);
    assert_eq!(reads.count(), 1);
}

#[test]
fn a_dead_bus_in_a_unit_chain_ends_the_scan() {
    let (disc, udf, vobs) = interleaved_alternates();
    let mut reader = FaultyDisc::new(disc, &[vobs + 110], Fault::Ended, 0);
    let r = scan_dvd_titles(&mut reader, &udf);
    assert!(matches!(&r, Err(e) if e.ends(&reader)), "{r:?}");
}

// Reads the disc, but every sector from `vobs` on is a unit of its own, whose pack names the next.
struct OneSectorUnits {
    disc: MemDisc,
    vobs: u32,
    pack: [u8; SECTOR_BYTES],
}

impl SectorRead for OneSectorUnits {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> std::io::Result<usize> {
        if lba < self.vobs {
            return self.disc.read_sectors(lba, buf, retry);
        }
        buf.copy_from_slice(&self.pack);
        Ok(buf.len())
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }
}

// Titles 1 and 2 share a cell of just over half the units, and title 3 has one of its own. The
// second time the units are too many to hold, and for the other cell too many to read.
#[test]
fn a_scan_follows_a_bounded_number_of_units() {
    let units = MAX_SCAN_UNITS as u32 / 2 + 1;
    let pgc = |first: u32| {
        build_pgc(
            HALF_MINUTE,
            &[(0x04, HALF_MINUTE, first, first + units - 1)],
            &[1],
        )
    };
    let vts = build_vts_ifo(100, &[pgc(0), pgc(0), pgc(units)]);
    let (disc, udf) = video_ts_disc(&[("VIDEO_TS.IFO", &vmg_of(3)), ("VTS_01_0.IFO", &vts)]);
    let mut reader = OneSectorUnits {
        disc,
        vobs: IFO_LBA + 100,
        pack: packs(&[(0, 1, 1)]).sector(0),
    };
    let (titles, events) = capture(|| scan_dvd_titles(&mut reader, &udf).expect("scan").0);
    let extents: Vec<_> = titles.iter().map(|t| t.extents.len()).collect();
    assert_eq!(extents, [units as usize, 1, 1]);
    let causes: Vec<_> = events.iter().filter_map(|e| e.field("cause")).collect();
    assert_eq!(causes, [UNITS_SPENT; 2]);
}

// Scans a title of one interleaved cell, 100-129, with these packs, whose last VOBU starts at
// `last_vobu` by the IFO. Gives its extents, from the title VOBs, and whether they are exact.
fn scan_chain(last_vobu: u32, chain: &[(u32, u32, u32)]) -> (Vec<(u32, u32)>, bool) {
    let mut vts = programs(&[&[(100, 129)]]);
    poke(&mut vts, 1, CATEGORY, 0x0400);
    let cell = pgc_at(&vts, 0) + PGC_CELLS;
    put32(&mut vts, cell + 16, last_vobu);
    let files: [(&str, &[u8]); 2] = [("VIDEO_TS.IFO", &vmg_of(1)), ("VTS_01_0.IFO", &vts)];
    let (mut disc, udf) = video_ts_disc(&files);
    let vobs = IFO_LBA + 100;
    for &(at, end, next) in chain {
        nav_pack(&mut disc, vobs + at, end, next);
    }
    let (titles, ..) = scan_dvd_titles(&mut disc, &udf).expect("scan");
    let extents = spans(&titles[0].extents);
    let extents = extents.iter().map(|&(at, n)| (at - vobs, n)).collect();
    let segments = &titles[0].selection_evidence.segments;
    (extents, !segments.is_empty())
}

// The last unit is 120-124. A last VOBU outside the cell says nothing.
#[test]
fn a_chain_that_holds_the_last_vobu_is_followed() {
    let units = vec![(100, 5), (110, 5), (120, 5)];
    for last_vobu in [0, 99, 120, 124, 130, u32::MAX] {
        let chain = [(100, 4, 10), (110, 4, 10), (120, 4, LAST_UNIT)];
        let got = scan_chain(last_vobu, &chain);
        assert_eq!(got, (units.clone(), true), "{last_vobu}");
    }
}

// The rest of the cell would be missing: it is read whole.
#[test]
fn a_chain_that_ends_before_the_last_vobu_is_damage() {
    for (last_vobu, chain) in [
        (120, &[(100, 4, 10), (110, 4, LAST_UNIT)][..]),
        (120, &[(100, 4, 10), (110, 4, 0)]),
        // The next unit is past the cell.
        (120, &[(100, 4, 10), (110, 4, 500)]),
        // One sector, and at the end of the cell.
        (125, &[(100, 4, 10), (110, 4, 10), (120, 4, LAST_UNIT)]),
        (129, &[(100, 4, LAST_UNIT)]),
    ] {
        let (got, events) = capture(|| scan_chain(last_vobu, chain));
        assert_eq!(got, (vec![(100, 30)], false), "{last_vobu}: {chain:x?}");
        let causes: Vec<_> = events.iter().filter_map(|e| e.field("cause")).collect();
        assert_eq!(causes, [CHAIN_UNREADABLE], "{last_vobu}: {chain:x?}");
    }
}
