use super::*;
use crate::pes::PesSource as _;
use std::io::Cursor;

const DISPLAY_UNIT: u32 = 0x54B2;

fn el(id: u32, body: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_id(&mut v, id).unwrap();
    ebml::write_size(&mut v, body.len() as u64).unwrap();
    v.extend_from_slice(body);
    v
}

// EditionFlagDefault is the two-byte ID 0x45DB mkvmerge writes; the default edition wins.
#[test]
fn the_default_edition_is_read_by_its_registered_id() {
    let atom = |name: &str| {
        let mut a = Vec::new();
        ebml::write_uint(&mut a, ebml::CHAPTER_TIME_START, 0).unwrap();
        let mut d = Vec::new();
        ebml::write_string(&mut d, ebml::CHAP_STRING, name).unwrap();
        a.extend(el(ebml::CHAPTER_DISPLAY, &d));
        el(ebml::CHAPTER_ATOM, &a)
    };
    let first = el(ebml::EDITION_ENTRY, &atom("first"));
    let mut second = vec![0x45, 0xDB, 0x81, 0x01];
    second.extend(atom("second"));
    let mut body = first;
    body.extend(el(ebml::EDITION_ENTRY, &second));
    let chapters = parse_chapters(&body).unwrap();
    assert_eq!(chapters.len(), 1);
    assert_eq!(chapters[0].name, "second");
}

fn encoding(order: u64, algo: u64, settings: &[u8]) -> Vec<u8> {
    let mut comp = Vec::new();
    ebml::write_uint(&mut comp, CONTENT_COMP_ALGO, algo).unwrap();
    if !settings.is_empty() {
        ebml::write_binary(&mut comp, CONTENT_COMP_SETTINGS, settings).unwrap();
    }
    let mut body = Vec::new();
    ebml::write_uint(&mut body, CONTENT_ENCODING_ORDER, order).unwrap();
    body.extend(el(CONTENT_COMPRESSION, &comp));
    el(CONTENT_ENCODING, &body)
}

fn parse_encodings(list: &[Vec<u8>]) -> io::Result<Encodings> {
    let body = list.concat();
    parse_content_encodings(&mut Cursor::new(&body), body.len() as u64)
}

#[test]
fn content_encodings_decode_highest_order_first() {
    let enc = parse_encodings(&[encoding(0, 0, &[]), encoding(1, 3, b"AB")]).unwrap();
    assert_eq!(
        enc.frames,
        vec![Decode::Prefix(b"AB".to_vec()), Decode::Zlib]
    );
}

#[test]
fn content_comp_algos_other_than_zlib_and_header_strip_are_undecodable() {
    for algo in [1, 2] {
        let enc = parse_encodings(&[encoding(0, algo, &[])]).unwrap();
        assert!(enc.undecodable, "algo {algo}");
        assert!(enc.frames.is_empty());
    }
}

#[test]
fn content_encodings_per_track_are_capped() {
    let n = MAX_CONTENT_ENCODINGS as u64;
    let list = |n| (0..n).map(|o| encoding(o, 0, &[])).collect::<Vec<_>>();
    assert!(parse_encodings(&list(n)).is_ok());
    assert!(parse_encodings(&list(n + 1)).is_err());
}

#[test]
fn display_unit_unknown_ignores_the_declared_display_size() {
    let meta = |unit| VideoMeta {
        pixel_width: 1920,
        pixel_height: 1080,
        display_width: Some(4),
        display_height: Some(3),
        display_unit: unit,
        ..VideoMeta::default()
    };
    let res = Resolution::R1080p;
    assert_eq!(meta(0).display_aspect(res), Some((4, 3)));
    assert_eq!(meta(DISPLAY_UNIT_UNKNOWN).display_aspect(res), None);
}

#[test]
fn primaries_map_to_their_color_spaces() {
    assert_eq!(color_space_from_primaries(5), ColorSpace::Bt470bg);
    assert_eq!(color_space_from_primaries(6), ColorSpace::Smpte170m);
}

#[test]
fn default_duration_matches_only_within_a_hundredth_of_a_percent() {
    for (ns, want) in [
        (41_708_333, FrameRate::F23_976),
        (41_666_667, FrameRate::F24),
        (33_366_667, FrameRate::F29_97),
        (33_333_333, FrameRate::F30),
        (16_683_350, FrameRate::F59_94),
        (16_666_667, FrameRate::F60),
    ] {
        assert_eq!(frame_rate_from_ns(ns), want, "{ns} ns");
    }
}

fn uint(id: u32, val: u64) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_uint(&mut v, id, val).unwrap();
    v
}

fn string(id: u32, val: &str) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_string(&mut v, id, val).unwrap();
    v
}

fn entry(tnum: u64, ttype: u64, codec_id: &str, extra: &[u8]) -> Vec<u8> {
    let body = [
        uint(ebml::TRACK_NUMBER, tnum),
        uint(ebml::TRACK_TYPE, ttype),
        string(ebml::CODEC_ID, codec_id),
        extra.to_vec(),
    ]
    .concat();
    el(ebml::TRACK_ENTRY, &body)
}

fn mkv(entries: &[Vec<u8>], cluster: &[u8]) -> Vec<u8> {
    let mut out = el(ebml::EBML, &[]);
    ebml::write_id(&mut out, ebml::SEGMENT).unwrap();
    ebml::write_unknown_size(&mut out).unwrap();
    out.extend(el(ebml::INFO, &[]));
    out.extend(el(ebml::TRACKS, &entries.concat()));
    out.extend_from_slice(cluster);
    out
}

fn open(bytes: Vec<u8>) -> MkvStream {
    MkvStream::open(Cursor::new(bytes)).expect("opens")
}

fn video_with(video_children: &[u8], extra: &[u8]) -> VideoStream {
    let body = [el(ebml::VIDEO, video_children), extra.to_vec()].concat();
    let s = open(mkv(&[entry(1, 1, ebml::CODEC_H264, &body)], &[]));
    match &s.info().streams[0] {
        Stream::Video(v) => v.clone(),
        other => panic!("expected video, got {other:?}"),
    }
}

fn dims(w: u64, h: u64) -> Vec<u8> {
    [uint(ebml::PIXEL_WIDTH, w), uint(ebml::PIXEL_HEIGHT, h)].concat()
}

#[test]
fn a_scope_frame_keeps_its_shape_on_remux() {
    let v = video_with(&dims(1920, 800), &[]);
    let t = MkvTrack::video(&v);
    assert_eq!(
        u64::from(t.display_width) * 800,
        u64::from(t.display_height) * 1920,
        "display {}x{} must keep the 2.4:1 source shape",
        t.display_width,
        t.display_height
    );
}

#[test]
fn an_anamorphic_display_size_survives_remux() {
    let video = [
        dims(720, 576),
        uint(ebml::DISPLAY_WIDTH, 1024),
        uint(ebml::DISPLAY_HEIGHT, 576),
    ]
    .concat();
    let t = MkvTrack::video(&video_with(&video, &[]));
    assert_eq!((t.display_width, t.display_height), (1024, 576));
}

#[test]
fn a_dar_unit_display_size_is_read_as_a_ratio() {
    let video = [
        dims(720, 480),
        uint(ebml::DISPLAY_WIDTH, 4),
        uint(ebml::DISPLAY_HEIGHT, 3),
        uint(DISPLAY_UNIT, 3),
    ]
    .concat();
    let t = MkvTrack::video(&video_with(&video, &[]));
    assert_eq!((t.display_width, t.display_height), (640, 480));
}

#[test]
fn square_pixel_hd_declares_no_display_aspect() {
    assert_eq!(video_with(&dims(1920, 1080), &[]).display_aspect, None);
}

#[test]
fn an_absurd_pixel_height_is_not_truncated_to_a_real_one() {
    let v = video_with(&dims(1920, (1u64 << 32) + 1080), &[]);
    assert_ne!(v.resolution, Resolution::R1080p);
}

fn colour(m: u64, t: u64, p: u64, r: u64) -> Vec<u8> {
    let body = [
        uint(ebml::MATRIX_COEFFICIENTS, m),
        uint(ebml::TRANSFER_CHARACTERISTICS, t),
        uint(ebml::PRIMARIES, p),
        uint(ebml::RANGE, r),
    ]
    .concat();
    el(ebml::COLOUR, &body)
}

#[test]
fn hdr10_colour_is_read_back_and_rewritten() {
    let video = [dims(3840, 2160), colour(9, 16, 9, 1)].concat();
    let v = video_with(&video, &[]);
    assert_eq!(
        v.measured_cicp,
        Some(MeasuredCicp {
            matrix: 9,
            transfer: 16,
            primaries: 9,
            range: 1
        })
    );
    assert_eq!(v.hdr, HdrFormat::Hdr10);
    assert_eq!(v.color_space, ColorSpace::Bt2020);
    assert_eq!(super::super::mkv::cicp_for_video(&v), (9, 16, 9, 1));
}

#[test]
fn an_hlg_transfer_reads_as_hlg() {
    let video = [dims(3840, 2160), colour(9, 18, 9, 1)].concat();
    assert_eq!(video_with(&video, &[]).hdr, HdrFormat::Hlg);
}

#[test]
fn no_colour_element_measures_nothing() {
    let v = video_with(&dims(1920, 1080), &[]);
    assert_eq!(v.measured_cicp, None);
    assert_eq!(v.hdr, HdrFormat::Sdr);
    assert_eq!(v.color_space, ColorSpace::Unknown);
    assert_eq!(crate::mux::mkv::cicp_for_video(&v), (2, 2, 2, 1));
}

#[test]
fn default_duration_is_read_back_as_the_frame_rate() {
    for (ns, rate) in [
        (41_708_333, FrameRate::F23_976),
        (40_000_000, FrameRate::F25),
        (16_683_333, FrameRate::F59_94),
    ] {
        let extra = uint(ebml::DEFAULT_DURATION, ns);
        let v = video_with(&dims(1920, 1080), &extra);
        assert_eq!(v.frame_rate, rate, "{ns} ns");
        assert_eq!(MkvTrack::video(&v).default_duration_ns, ns);
    }
    let odd = uint(ebml::DEFAULT_DURATION, 12_345_678);
    assert_eq!(
        video_with(&dims(1920, 1080), &odd).frame_rate,
        FrameRate::Unknown
    );
}

// ContentEncodings (RFC 9559 5.1.4.1.31): header stripping and zlib are undone on read.
const CONTENT_ENCODINGS: u32 = 0x6D80;
const CONTENT_ENCODING: u32 = 0x6240;
const CONTENT_ENCODING_SCOPE: u32 = 0x5032;
const CONTENT_ENCODING_TYPE: u32 = 0x5033;
const CONTENT_COMPRESSION: u32 = 0x5034;
const CONTENT_COMP_ALGO: u32 = 0x4254;
const CONTENT_COMP_SETTINGS: u32 = 0x4255;
const CONTENT_ENCRYPTION: u32 = 0x5035;

fn encodings(encoding_children: &[u8]) -> Vec<u8> {
    el(CONTENT_ENCODINGS, &el(CONTENT_ENCODING, encoding_children))
}

fn compression(algo: Option<u64>, settings: &[u8]) -> Vec<u8> {
    let mut body = algo.map_or_else(Vec::new, |a| uint(CONTENT_COMP_ALGO, a));
    if !settings.is_empty() {
        ebml::write_binary(&mut body, CONTENT_COMP_SETTINGS, settings).unwrap();
    }
    el(CONTENT_COMPRESSION, &body)
}

fn one_block_cluster(track: u8, payload: &[u8]) -> Vec<u8> {
    let mut block = vec![0x80 | track, 0x00, 0x00, 0x80];
    block.extend_from_slice(payload);
    let mut c = el(ebml::CLUSTER, &[]);
    c.truncate(c.len() - 1);
    ebml::write_unknown_size(&mut c).unwrap();
    c.extend(uint(ebml::CLUSTER_TIMESTAMP, 0));
    c.extend(el(ebml::SIMPLE_BLOCK, &block));
    c
}

fn zlib(data: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

#[test]
fn header_stripped_frames_get_their_header_back() {
    let enc = encodings(&compression(Some(3), &[0x0B, 0x77]));
    let bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &enc)],
        &one_block_cluster(1, &[0x11, 0x22]),
    );
    let frames = drain_all(&mut open(bytes));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, vec![0x0B, 0x77, 0x11, 0x22]);
}

#[test]
fn zlib_compressed_vobsub_frames_are_inflated() {
    let packet = b"a vobsub packet, repeated repeated repeated".to_vec();
    let enc = encodings(&compression(None, &[]));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &one_block_cluster(1, &zlib(&packet)),
    );
    let frames = drain_all(&mut open(bytes));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, packet);
}

#[test]
fn a_zlib_scoped_codec_private_is_inflated() {
    let idx = b"size: 720x480\npalette: 000000".to_vec();
    let mut extra =
        encodings(&[uint(CONTENT_ENCODING_SCOPE, 3), compression(Some(0), &[])].concat());
    ebml::write_binary(&mut extra, ebml::CODEC_PRIVATE, &zlib(&idx)).unwrap();
    let s = open(mkv(&[entry(1, 17, ebml::CODEC_VOBSUB, &extra)], &[]));
    assert_eq!(s.codec_private(0), Some(idx));
}

#[test]
fn an_encrypted_track_is_dropped_and_its_blocks_counted() {
    let enc = encodings(&[uint(CONTENT_ENCODING_TYPE, 1), el(CONTENT_ENCRYPTION, &[])].concat());
    let bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &enc)],
        &one_block_cluster(1, &[0xDE, 0xAD]),
    );
    let mut s = open(bytes);
    assert!(
        s.info().streams.is_empty(),
        "no stream for an undecodable track"
    );
    assert!(drain_all(&mut s).is_empty());
    assert_eq!(s.errors(), 1);
    assert!(s.lost_bytes() > 0);
}

#[test]
fn a_zlib_bomb_is_refused_past_the_block_cap() {
    let big = zlib(&vec![0u8; 4096]);
    assert!(inflate_capped(&big, 4096).is_ok());
    assert!(inflate_capped(&big, 4095).is_err());
}

// A BitDepth-less PCM track next to a flood of empty blocks of another track.
#[test]
fn a_pcm_depth_probe_stops_buffering_at_a_frame_cap() {
    let n = 3 * PROBE_MAX_FRAMES;
    let mut c = el(ebml::CLUSTER, &[]);
    c.truncate(c.len() - 1);
    ebml::write_unknown_size(&mut c).unwrap();
    c.extend(uint(ebml::CLUSTER_TIMESTAMP, 0));
    for _ in 0..n {
        c.extend(el(ebml::SIMPLE_BLOCK, &[0x82, 0x00, 0x00, 0x80]));
    }
    let bytes = mkv(
        &[
            entry(1, 2, ebml::CODEC_PCM_LE, &[]),
            entry(2, 2, ebml::CODEC_AC3, &[]),
        ],
        &c,
    );
    let s = open(bytes);
    let Mode::Read(rs) = &s.mode else {
        panic!("read mode")
    };
    assert!(
        rs.pending.len() <= PROBE_MAX_FRAMES,
        "{} frames buffered by the probe",
        rs.pending.len()
    );
}

#[test]
fn a_tracks_element_past_the_entry_cap_is_rejected() {
    let entries: Vec<_> = (1..=MAX_TRACK_ENTRIES as u64 + 1)
        .map(|n| entry(n, 99, "X", &[]))
        .collect();
    let e = MkvStream::open(Cursor::new(mkv(&entries, &[]))).err();
    assert!(e.is_some(), "{} entries accepted", entries.len());
    let at_cap: Vec<_> = (1..=MAX_TRACK_ENTRIES as u64)
        .map(|n| entry(n, 99, "X", &[]))
        .collect();
    assert!(MkvStream::open(Cursor::new(mkv(&at_cap, &[]))).is_ok());
}

#[test]
fn a_duplicate_track_number_is_rejected() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(1, 2, ebml::CODEC_DTS, &[]),
    ];
    assert!(MkvStream::open(Cursor::new(mkv(&entries, &[]))).is_err());
}

#[test]
fn a_high_track_number_on_a_dropped_track_type_does_not_fail_the_file() {
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(0x1000, 0x21, "D_WEBVTT/METADATA", &[]),
    ];
    let s = MkvStream::open(Cursor::new(mkv(&entries, &[]))).expect("opens");
    assert_eq!(s.info().streams.len(), 1);
}

fn audio_language(extra: &[u8]) -> String {
    let s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, extra)], &[]));
    match &s.info().streams[0] {
        Stream::Audio(a) => a.language.to_string(),
        other => panic!("expected audio, got {other:?}"),
    }
}

#[test]
fn a_missing_language_reads_as_the_matroska_default_english() {
    assert_eq!(audio_language(&[]), "eng");
}

#[test]
fn language_bcp47_overrides_the_legacy_language() {
    let extra = [
        string(ebml::LANGUAGE, "eng"),
        string(LANGUAGE_BCP47, "fr-CA"),
    ]
    .concat();
    assert_eq!(audio_language(&extra), "fra");
    assert_eq!(audio_language(&string(LANGUAGE_BCP47, "deu")), "deu");
    assert_eq!(audio_language(&string(LANGUAGE_BCP47, "x-klingon")), "und");
}

fn probe_info(info: &[u8]) -> MkvProbe {
    let mut out = el(ebml::EBML, &[]);
    ebml::write_id(&mut out, ebml::SEGMENT).unwrap();
    ebml::write_unknown_size(&mut out).unwrap();
    out.extend(el(ebml::INFO, info));
    out.extend(el(ebml::TRACKS, &entry(1, 1, ebml::CODEC_H264, &[])));
    probe_mkv(Cursor::new(out)).unwrap()
}

fn duration(ticks: f64) -> Vec<u8> {
    el(ebml::DURATION, &ticks.to_be_bytes())
}

#[test]
fn a_zero_timestamp_scale_times_the_duration_like_the_frames() {
    let p = probe_info(&[uint(ebml::TIMESTAMP_SCALE, 0), duration(5000.0)].concat());
    assert_eq!(p.timestamp_scale, 1_000_000);
    assert_eq!(p.duration_secs, Some(5.0));
}

#[test]
fn a_non_finite_or_negative_duration_is_absent() {
    for bad in [f64::NAN, f64::INFINITY, -1.0] {
        assert_eq!(probe_info(&duration(bad)).duration_secs, None, "{bad}");
    }
}

fn cluster_of(blocks: &[&[u8]]) -> Vec<u8> {
    let mut c = el(ebml::CLUSTER, &[]);
    c.truncate(c.len() - 1);
    ebml::write_unknown_size(&mut c).unwrap();
    c.extend(uint(ebml::CLUSTER_TIMESTAMP, 0));
    for b in blocks {
        c.extend(el(ebml::SIMPLE_BLOCK, b));
    }
    c
}

#[test]
fn a_long_form_track_number_vint_is_decoded() {
    let block = [0x08, 0, 0, 0, 1, 0x00, 0x00, 0x80, 0xAB];
    let bytes = mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster_of(&[&block]));
    let frames = drain_all(&mut open(bytes));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, [0xAB]);
}

#[test]
fn a_malformed_block_is_counted_not_silently_skipped() {
    let bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &[])],
        &cluster_of(&[
            &[0x81, 0x00],
            &[0x80, 0, 0, 0x80, 1],
            &[0x81, 0, 0, 0x80, 2],
        ]),
    );
    let mut s = open(bytes);
    assert_eq!(drain_all(&mut s).len(), 1);
    assert_eq!(s.errors(), 2);
    assert_eq!(s.lost_bytes(), 7);
}

#[test]
fn a_sampling_frequency_maps_only_to_its_own_standard_rate() {
    for (hz, want) in [
        (48000.0, SampleRate::S48),
        (47999.99, SampleRate::S48),
        (44100.0, SampleRate::S44_1),
        (96000.0, SampleRate::S96),
        (64000.0, SampleRate::Unknown),
        (128000.0, SampleRate::Unknown),
        (32000.0, SampleRate::Unknown),
    ] {
        let audio = el(
            ebml::AUDIO,
            &el(ebml::SAMPLING_FREQUENCY, &f64::to_be_bytes(hz)),
        );
        let s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &audio)], &[]));
        let Stream::Audio(a) = &s.info().streams[0] else {
            panic!("audio")
        };
        assert_eq!(a.sample_rate, want, "{hz}");
    }
}

#[test]
fn a_corrupt_zlib_frame_is_dropped_and_counted_not_fatal() {
    let good = b"a vobsub packet".to_vec();
    let mut bad_block = vec![0x81, 0x00, 0x00, 0x80];
    bad_block.extend_from_slice(&[0x78, 0x9C, 0xFF, 0xFF, 0xFF]);
    let mut good_block = vec![0x81, 0x00, 0x00, 0x80];
    good_block.extend(zlib(&good));
    let enc = encodings(&compression(None, &[]));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[&bad_block, &good_block]),
    );
    let mut s = open(bytes);
    let frames = drain_all(&mut s);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, good);
    assert_eq!(s.errors(), 1);
    assert_eq!(s.lost_bytes(), 5);
}

// The decode cap is one budget per block: two laced frames that each fit the cap
// alone cannot both inflate (a 256-frame block would otherwise hold 256x the cap).
#[test]
fn laced_zlib_frames_share_one_block_budget() {
    let frame = zlib(&vec![0u8; MAX_BLOCK_SIZE as usize * 5 / 8]);
    // Fixed-size lacing (flags 0x04): count-1, then equal-size frames.
    let mut block = vec![0x81, 0x00, 0x00, 0x84, 0x01];
    block.extend_from_slice(&frame);
    block.extend_from_slice(&frame);
    let enc = encodings(&compression(None, &[]));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[&block]),
    );
    let mut s = open(bytes);
    let frames = drain_all(&mut s);
    assert_eq!(frames.len(), 1, "the second frame is past the block budget");
    assert_eq!(s.errors(), 1);
}

#[test]
fn a_corrupt_compressed_codec_private_drops_the_track_not_the_file() {
    let mut extra =
        encodings(&[uint(CONTENT_ENCODING_SCOPE, 2), compression(Some(0), &[])].concat());
    ebml::write_binary(&mut extra, ebml::CODEC_PRIVATE, &[0x78, 0x9C, 0xFF]).unwrap();
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(2, 17, ebml::CODEC_VOBSUB, &extra),
    ];
    let s = MkvStream::open(Cursor::new(mkv(&entries, &[]))).expect("file still opens");
    assert_eq!(s.info().streams.len(), 1);
    let p = probe_mkv(Cursor::new(mkv(&entries, &[]))).expect("probe still works");
    assert_eq!(p.tracks.len(), 2);
}

#[test]
fn a_block_group_of_a_dropped_track_is_counted_once() {
    let enc = encodings(&[uint(CONTENT_ENCODING_TYPE, 1), el(CONTENT_ENCRYPTION, &[])].concat());
    let group = [
        el(ebml::BLOCK, &[0x81, 0x00, 0x00, 0x00, 0xDE]),
        el(ebml::BLOCK_ADDITIONS, &[0u8; 4]),
    ]
    .concat();
    let mut c = el(ebml::CLUSTER, &[]);
    c.truncate(c.len() - 1);
    ebml::write_unknown_size(&mut c).unwrap();
    c.extend(uint(ebml::CLUSTER_TIMESTAMP, 0));
    c.extend(el(ebml::BLOCK_GROUP, &group));
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &enc)], &c));
    assert!(drain_all(&mut s).is_empty());
    assert_eq!(s.errors(), 1);
}

#[test]
fn a_cropped_square_pixel_frame_declares_no_display_aspect() {
    let video = [
        dims(1920, 1080),
        uint(PIXEL_CROP_TOP, 140),
        uint(PIXEL_CROP_BOTTOM, 140),
    ]
    .concat();
    assert_eq!(video_with(&video, &[]).display_aspect, None);
}

fn drain_all(s: &mut MkvStream) -> Vec<crate::pes::PesFrame> {
    let mut out = Vec::new();
    while let Some(f) = s.read().expect("no read error") {
        out.push(f);
    }
    out
}

// The WARN/other events whose message contains `text`.
fn events_with<'a>(
    events: &'a [crate::testlog::CapturedEvent],
    text: &str,
) -> Vec<&'a crate::testlog::CapturedEvent> {
    events
        .iter()
        .filter(|e| e.message().contains(text))
        .collect()
}

#[test]
fn a_dts_hd_track_is_told_apart_by_its_generated_name() {
    for (name, want, secondary) in [
        ("DTS-HD Master Audio 5.1", Codec::DtsHdMa, false),
        ("DTS-HD Master Audio", Codec::DtsHdMa, false),
        ("DTS-HD High Resolution 7.1", Codec::DtsHdHr, false),
        ("DTS Express 2.0", Codec::DtsHdHr, true),
        ("DTS 5.1", Codec::Dts, false),
        ("", Codec::Dts, false),
        ("DTS-HD Master Audiophile", Codec::Dts, false),
        ("(US) DTS-HD Master Audio 5.1", Codec::DtsHdMa, false),
        ("(Latin America) DTS Express 2.0", Codec::DtsHdHr, true),
        ("(US) DTS 5.1", Codec::Dts, false),
        ("(Commentary)", Codec::Dts, false),
    ] {
        let extra = string(ebml::TRACK_NAME, name);
        let s = open(mkv(&[entry(1, 2, ebml::CODEC_DTS, &extra)], &[]));
        match &s.info().streams[0] {
            Stream::Audio(a) => {
                assert_eq!(a.codec, want, "{name:?}");
                assert_eq!(a.secondary, secondary, "{name:?}");
            }
            other => panic!("expected audio, got {other:?}"),
        }
    }
}

#[test]
fn a_dolby_vision_mapping_survives_remux() {
    let mapping = |bl_byte: u8| {
        let mut rec = vec![0u8; 24];
        rec[..5].copy_from_slice(&[0x01, 0x00, 0x0E, bl_byte, 0x60]);
        let body = [
            uint(ebml::BLOCK_ADD_ID_TYPE, 0x6476_6343),
            el(ebml::BLOCK_ADD_ID_EXTRA_DATA, &rec),
        ]
        .concat();
        (el(ebml::BLOCK_ADDITION_MAPPING, &body), rec)
    };

    let (extra, rec) = mapping(0x36);
    let v = video_with(&dims(1920, 1080), &extra);
    assert_eq!(v.hdr, HdrFormat::DolbyVision);
    assert!(v.secondary, "a record without a base layer is the EL");
    let written = MkvTrack::video(&v).dv_config.unwrap();
    assert_eq!(written[..5], rec[..5]);

    let (extra, _) = mapping(0x37);
    let v = video_with(&dims(1920, 1080), &extra);
    assert_eq!(v.hdr, HdrFormat::DolbyVision);
    assert!(!v.secondary);

    let truncated = el(ebml::BLOCK_ADDITION_MAPPING, &[0x41]);
    let v = video_with(&dims(1920, 1080), &truncated);
    assert_eq!(v.hdr, HdrFormat::Sdr);
}

#[test]
fn container_hdr10_values_are_reported_as_not_carried() {
    let colour = el(ebml::COLOUR, &uint(ebml::MAX_CLL, 1000));
    let video = [dims(3840, 2160), colour].concat();
    let (_, events) = crate::testlog::capture(|| video_with(&video, &[]));
    assert_eq!(events_with(&events, "not carried").len(), 1);
}

#[test]
fn a_vobsub_palette_reaches_the_subtitle_stream() {
    let idx = b"size: 720x480\npalette: 000000".to_vec();
    let codec_data = |codec_id: &str| {
        let extra = el(ebml::CODEC_PRIVATE, &idx);
        let s = open(mkv(&[entry(1, 17, codec_id, &extra)], &[]));
        match &s.info().streams[0] {
            Stream::Subtitle(t) => t.codec_data.as_deref().map(<[u8]>::to_vec),
            other => panic!("expected a subtitle, got {other:?}"),
        }
    };
    assert_eq!(codec_data(ebml::CODEC_VOBSUB), Some(idx.clone()));
    assert_eq!(codec_data(ebml::CODEC_PGS), None);
}

#[test]
fn an_interlaced_track_stays_interlaced_on_remux() {
    let interlaced = uint(ebml::FLAG_INTERLACED, 1);
    for (w, h, want) in [
        (720, 576, Resolution::R576i),
        (720, 480, Resolution::R480i),
        (1920, 1080, Resolution::R1080i),
    ] {
        let v = video_with(&[dims(w, h), interlaced.clone()].concat(), &[]);
        assert_eq!(v.resolution, want);
        assert!(MkvTrack::video(&v).interlaced);
    }
    let progressive = [dims(1920, 1080), uint(ebml::FLAG_INTERLACED, 2)].concat();
    assert_eq!(video_with(&progressive, &[]).resolution, Resolution::R1080p);
    let absent = video_with(&dims(1920, 1080), &[]);
    assert_eq!(absent.resolution, Resolution::R1080p);
}

#[test]
fn a_padded_height_is_1080_lines_and_a_missing_one_is_reported() {
    assert_eq!(
        video_with(&dims(1920, 1088), &[]).resolution,
        Resolution::R1080p
    );
    let (_, events) = crate::testlog::capture(|| video_with(&[], &[]));
    let warned = events_with(&events, "no PixelHeight");
    assert_eq!(warned.len(), 1);
    assert_eq!(warned[0].level, tracing::Level::WARN);
}

#[test]
fn a_large_track_number_opens_with_a_free_pid() {
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(2, 2, ebml::CODEC_AC3, &[]),
        entry(5000, 2, ebml::CODEC_AC3, &[]),
    ];
    let block = [0x53, 0x88, 0x00, 0x00, 0x80, 0xAB];
    let mut s = open(mkv(&entries, &cluster_of(&[&block])));
    let pids: Vec<u16> = s
        .info()
        .streams
        .iter()
        .map(|s| match s {
            Stream::Video(v) => v.pid,
            Stream::Audio(a) => a.pid,
            Stream::Subtitle(t) => t.pid,
        })
        .collect();
    assert_eq!(pids, [0x1011, 0x1100, 0x1101]);
    let frames = drain_all(&mut s);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].track, 2);
}

#[test]
fn a_source_cut_short_is_counted_not_a_clean_end() {
    let block: &[u8] = &[0x81, 0, 0, 0x80, 1];
    let tracks = el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[]));
    let body = [el(ebml::INFO, &[]), tracks, cluster_of(&[block])].concat();
    // A sized Segment declaring `extra` bytes more than the file holds.
    let sized = |extra: u64| {
        let mut out = el(ebml::EBML, &[]);
        ebml::write_id(&mut out, ebml::SEGMENT).unwrap();
        ebml::write_size(&mut out, body.len() as u64 + extra).unwrap();
        out.extend_from_slice(&body);
        out
    };

    let mut s = open(sized(100));
    assert_eq!(drain_all(&mut s).len(), 1);
    assert_eq!((s.errors(), s.lost_bytes()), (1, 100));
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 1, "counted once");

    let mut s = open(sized(0));
    drain_all(&mut s);
    assert_eq!(s.errors(), 0);

    let whole = mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster_of(&[block]));
    let mut cut = whole.clone();
    cut.extend_from_slice(&[0x1F, 0x43]);
    let mut s = open(cut);
    drain_all(&mut s);
    assert_eq!((s.errors(), s.lost_bytes()), (1, 1));

    let mut s = open(whole);
    drain_all(&mut s);
    assert_eq!(s.errors(), 0);
}

#[test]
fn an_earlier_loss_does_not_silence_the_3d_warning() {
    let group = [
        el(ebml::BLOCK, &[0x81, 0x00, 0x00, 0x00, 0xDE]),
        el(ebml::BLOCK_ADDITIONS, &[0u8; 4]),
    ]
    .concat();
    let mut cluster = cluster_of(&[&[0x81, 0x00]]);
    cluster.extend(el(ebml::BLOCK_GROUP, &group));
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
    let (_, events) = crate::testlog::capture(|| drain_all(&mut s));
    assert_eq!(events_with(&events, "base-view only").len(), 1);
    assert_eq!(events_with(&events, "malformed").len(), 1);
}

#[test]
fn a_block_of_an_undeclared_track_is_counted() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(2, 18, "B_BUTTONS", &[]),
    ];
    let cluster = cluster_of(&[
        &[0x81, 0, 0, 0x80, 1],
        &[0x89, 0, 0, 0x80, 1],
        &[0x82, 0, 0, 0x80, 1],
    ]);
    let mut s = open(mkv(&entries, &cluster));
    assert_eq!(drain_all(&mut s).len(), 1);
    assert_eq!((s.errors(), s.lost_bytes()), (1, 5));
}

#[test]
fn block_additions_of_a_track_no_output_carries_are_no_loss() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(2, 17, "S_TEXT/WEBVTT", &[]),
        entry(3, 18, "B_BUTTONS", &[]),
    ];
    let mut cluster = cluster_of(&[]);
    for n in 1..=3u8 {
        let group = [
            el(ebml::BLOCK, &[0x80 | n, 0x00, 0x00, 0x00, 0xDE]),
            el(ebml::BLOCK_ADDITIONS, &[0u8; 4]),
        ]
        .concat();
        cluster.extend(el(ebml::BLOCK_GROUP, &group));
    }
    let mut s = open(mkv(&entries, &cluster));
    let (_, events) = crate::testlog::capture(|| drain_all(&mut s));
    assert_eq!((s.errors(), s.lost_bytes()), (1, 4));
    let unknown = events_with(&events, "unknown codec");
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].level, tracing::Level::WARN);
}

// A SimpleBlock of track 1 holding `a` and `b` as a Xiph lace.
fn xiph_laced(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut block = vec![0x81, 0x00, 0x00, 0x82, 0x01];
    block.resize(block.len() + a.len() / 255, 0xFF);
    block.push((a.len() % 255) as u8);
    block.extend_from_slice(a);
    block.extend_from_slice(b);
    block
}

// The frames read and the losses counted from one zlib VobSub lace of `a` and `b`.
fn read_zlib_lace(a: &[u8], b: &[u8]) -> (usize, u64) {
    let enc = encodings(&compression(None, &[]));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[&xiph_laced(a, b)]),
    );
    let mut s = open(bytes);
    let frames = drain_all(&mut s);
    (frames.len(), s.errors())
}

#[test]
fn a_frame_inflating_past_the_budget_uses_it_up() {
    let a = zlib(&vec![0u8; MAX_BLOCK_SIZE as usize + 1]);
    assert_eq!(read_zlib_lace(&a, &zlib(b"good")), (0, 2));
}

#[test]
fn a_corrupt_laced_frame_leaves_the_budget_to_the_next() {
    let bad = [0x78, 0x9C, 0xFF, 0xFF, 0xFF];
    assert_eq!(read_zlib_lace(&bad, &zlib(b"good")), (1, 1));
}

// Info, one track, a Cluster and trailing metadata in a sized Segment. Also the offset of
// the end of the first SimpleBlock.
fn sized_segment(sized_cluster: bool) -> (Vec<u8>, usize) {
    let group = [
        el(ebml::BLOCK, &[0x81, 0, 1, 0, 4, 5]),
        uint(ebml::BLOCK_DURATION, 32),
    ]
    .concat();
    let head = [
        uint(ebml::CLUSTER_TIMESTAMP, 0),
        el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 1, 2, 3]),
    ]
    .concat();
    let body = [
        head.clone(),
        el(ebml::VOID, &[0; 5]),
        el(ebml::BLOCK_GROUP, &group),
    ]
    .concat();
    let cluster = if sized_cluster {
        el(ebml::CLUSTER, &body)
    } else {
        let mut c = el(ebml::CLUSTER, &[]);
        c.truncate(c.len() - 1);
        ebml::write_unknown_size(&mut c).unwrap();
        c.extend_from_slice(&body);
        c
    };
    let info_tracks = [
        el(ebml::INFO, &[]),
        el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[])),
    ]
    .concat();
    let segment = [
        info_tracks.clone(),
        cluster.clone(),
        el(ebml::CUES, &[0; 20]),
        el(ebml::TAGS, &[0; 20]),
    ]
    .concat();
    let whole = [el(ebml::EBML, &[]), el(ebml::SEGMENT, &segment)].concat();
    let cluster_at = whole.len() - segment.len() + info_tracks.len();
    let first_end = cluster_at + (cluster.len() - body.len()) + head.len();
    (whole, first_end)
}

// A file cut anywhere after its first frame ends with the loss counted, once.
#[test]
fn a_cut_at_any_byte_is_counted_once() {
    for sized_cluster in [true, false] {
        let (whole, first_end) = sized_segment(sized_cluster);
        let mut s = open(whole.clone());
        assert_eq!(drain_all(&mut s).len(), 2);
        assert_eq!(s.errors(), 0);
        for cut in first_end..whole.len() {
            let mut s = open(whole[..cut].to_vec());
            assert!(!drain_all(&mut s).is_empty(), "cut {cut}");
            assert_eq!(s.errors(), 1, "cut {cut}");
            assert!(s.lost_bytes() >= (whole.len() - cut) as u64, "cut {cut}");
            assert!(s.read().unwrap().is_none(), "cut {cut}");
            assert_eq!(s.errors(), 1, "cut {cut}");
        }
        // Cut inside the first block: no frame, so the source is invalid, not short.
        let e = open(whole[..first_end - 1].to_vec()).read().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some(crate::error::E_MKV_SOURCE_INVALID)
        );
    }
}

#[test]
fn a_block_cut_in_a_file_without_sizes_is_counted() {
    let block: &[u8] = &[0x81, 0, 0, 0x80, 1];
    let mut bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &[])],
        &cluster_of(&[block, block]),
    );
    bytes.pop();
    let mut s = open(bytes);
    assert_eq!(drain_all(&mut s).len(), 1);
    assert_eq!((s.errors(), s.lost_bytes()), (1, 5));
}

#[test]
fn a_void_before_the_segment_is_skipped() {
    let mut bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &[])],
        &one_block_cluster(1, &[1]),
    );
    let at = el(ebml::EBML, &[]).len();
    bytes.splice(at..at, el(ebml::VOID, &[0; 3]));
    probe_mkv(&bytes[..]).expect("probe");
    probe_mkv_with_cues(Cursor::new(bytes.clone())).expect("probe with cues");
    assert_eq!(drain_all(&mut open(bytes)).len(), 1);
}

// Compressed private data that is refused still uses up what the file may inflate.
#[test]
fn codec_private_bombs_share_one_budget() {
    let enc = encodings(&[uint(CONTENT_ENCODING_SCOPE, 3), compression(Some(0), &[])].concat());
    let bomb = zlib(&vec![0u8; MAX_CODEC_PRIVATE as usize + 1]);
    let small = zlib(b"size: 720x480\npalette: 000000");
    let entries: Vec<_> = [&bomb, &bomb, &bomb, &small]
        .into_iter()
        .zip(1u64..)
        .map(|(private, n)| {
            let mut extra = enc.clone();
            ebml::write_binary(&mut extra, ebml::CODEC_PRIVATE, private).unwrap();
            entry(n, 17, ebml::CODEC_VOBSUB, &extra)
        })
        .collect();
    let s = open(mkv(&entries, &[]));
    assert!(s.info().streams.is_empty());
}

// A size that overruns the Segment is corrupt, not a sign of a cut file.
#[test]
fn a_corrupt_size_in_a_whole_file_is_an_error() {
    let (mut bytes, _) = sized_segment(true);
    let void = el(ebml::VOID, &[0; 5]);
    let at = bytes.windows(void.len()).position(|w| w == void).unwrap();
    bytes[at + 1] = 0xFE;
    let mut s = open(bytes);
    assert!(s.read().unwrap().is_some());
    let e = s.read().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_SOURCE_INVALID)
    );
}

// With no sizes around it, an unknown ID may be payload read as a header.
#[test]
fn an_unknown_element_past_eof_in_a_file_without_sizes_is_an_error() {
    let block: &[u8] = &[0x81, 0, 0, 0x80, 1];
    let mut cluster = cluster_of(&[block]);
    ebml::write_id(&mut cluster, 0x4242).unwrap();
    ebml::write_size(&mut cluster, 1 << 20).unwrap();
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
    assert!(s.read().unwrap().is_some());
    let e = s.read().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_SOURCE_INVALID)
    );
}

// Audio ahead of the first picture does not make a file cut inside that picture usable.
#[test]
fn a_cut_inside_the_first_picture_is_an_error() {
    let audio: &[u8] = &[0x82, 0, 0, 0x80, 1];
    let video: &[u8] = &[0x81, 0, 0, 0x80, 1, 2, 3];
    let mut cluster = cluster_of(&[audio, video]);
    cluster.pop();
    let tracks = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(2, 2, ebml::CODEC_AC3, &[]),
    ];
    let mut s = open(mkv(&tracks, &cluster));
    assert_eq!(s.read().unwrap().expect("audio").track, 1);
    let e = s.read().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_SOURCE_INVALID)
    );
}

#[test]
fn an_empty_element_takes_its_default() {
    let extra = [
        el(ebml::FLAG_DEFAULT, &[]),
        el(ebml::AUDIO, &el(ebml::CHANNELS, &[])),
        el(ebml::LANGUAGE, &[]),
    ]
    .concat();
    let s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &extra)], &[]));
    assert!(s.info().selection_evidence.declared[0].default);
    match &s.info().streams[0] {
        Stream::Audio(a) => {
            assert_eq!(a.channels, crate::disc::AudioChannels::Mono);
            assert_eq!(a.language.to_string(), "eng");
        }
        other => panic!("expected audio, got {other:?}"),
    }

    let atom = el(ebml::CHAPTER_ATOM, &el(ebml::CHAPTER_FLAG_ENABLED, &[]));
    let chapters = parse_chapters(&el(ebml::EDITION_ENTRY, &atom)).unwrap();
    assert_eq!(chapters.len(), 1);
}

// Tracks may be written again later in the Segment (RFC 9559 5.1.4).
#[test]
fn a_repeated_tracks_element_is_read_once() {
    let tracks = el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[]));
    let mut bytes = el(ebml::EBML, &[]);
    ebml::write_id(&mut bytes, ebml::SEGMENT).unwrap();
    ebml::write_unknown_size(&mut bytes).unwrap();
    bytes.extend(el(ebml::INFO, &[]));
    bytes.extend_from_slice(&tracks);
    bytes.extend_from_slice(&tracks);
    bytes.extend(one_block_cluster(1, &[1]));
    let mut s = open(bytes);
    assert_eq!(s.info().streams.len(), 1);
    assert_eq!(drain_all(&mut s).len(), 1);
}

#[test]
fn bytes_after_a_sized_segment_are_not_read() {
    let id3 = [&b"TAG"[..], &[b' '; 125]].concat();
    for sized_cluster in [true, false] {
        let (whole, _) = sized_segment(sized_cluster);
        for tail in [&[0u8; 16][..], &id3, &[0x1A]] {
            let mut s = open([&whole[..], tail].concat());
            assert_eq!(drain_all(&mut s).len(), 2, "{sized_cluster} {tail:?}");
            assert_eq!(s.errors(), 0, "{sized_cluster} {tail:?}");
            assert!(s.read().unwrap().is_none());
        }
    }

    // A Cluster past the end: the Segment's size was too small, and it is still the title, also
    // behind an element this reader does not know.
    let block = el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 9]);
    let body = [uint(ebml::CLUSTER_TIMESTAMP, 0), block].concat();
    for between in [vec![], el(0x4242, &[0; 4])] {
        let (whole, _) = sized_segment(true);
        let bytes = [whole, between, el(ebml::CLUSTER, &body)].concat();
        assert_eq!(drain_all(&mut open(bytes)).len(), 3);
    }

    // An earlier Cluster declaring more than the file holds is still a cut.
    let second = el(ebml::CLUSTER, &body);
    let mut overlong = Vec::new();
    ebml::write_id(&mut overlong, ebml::CLUSTER).unwrap();
    ebml::write_size(&mut overlong, (body.len() + second.len() + 100) as u64).unwrap();
    overlong.extend_from_slice(&body);
    let segment = [
        el(ebml::INFO, &[]),
        el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[])),
        overlong,
        second,
    ]
    .concat();
    let mut s = open([el(ebml::EBML, &[]), el(ebml::SEGMENT, &segment)].concat());
    assert_eq!(drain_all(&mut s).len(), 2);
    assert_eq!((s.errors(), s.lost_bytes()), (1, 100));
}

// CRC-32, Position, PrevSize and Attachments are legal where a cut can fall.
#[test]
fn a_cut_inside_any_legal_child_is_counted() {
    let block: &[u8] = &[0x81, 0, 0, 0x80, 1];
    for id in [0xBF, 0xA7, 0xAB, 0x1941_A469] {
        let mut cluster = cluster_of(&[block]);
        ebml::write_id(&mut cluster, id).unwrap();
        ebml::write_size(&mut cluster, 1 << 20).unwrap();
        let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
        assert!(s.read().unwrap().is_some());
        assert!(s.read().expect("a cut, not bad data").is_none(), "{id:#x}");
        assert_eq!(s.errors(), 1, "{id:#x}");
    }
}

#[test]
fn the_first_default_edition_wins() {
    let edition = |flag: u64, name: &str| {
        let display = el(ebml::CHAPTER_DISPLAY, &string(ebml::CHAP_STRING, name));
        let atom = el(ebml::CHAPTER_ATOM, &display);
        let flag = uint(ebml::EDITION_FLAG_DEFAULT, flag);
        el(ebml::EDITION_ENTRY, &[flag, atom].concat())
    };
    let body = [
        edition(0, "first"),
        edition(1, "second"),
        edition(1, "third"),
        edition(0, "fourth"),
    ]
    .concat();
    let chapters = parse_chapters(&body).unwrap();
    assert_eq!(chapters.len(), 1);
    assert_eq!(chapters[0].name, "second");
}

#[test]
fn a_void_after_the_segment_is_not_more_of_the_title() {
    let (whole, _) = sized_segment(true);
    let void = el(ebml::VOID, &[0; 5]);
    let mut s = open([&whole[..], &void, &[0; 16]].concat());
    assert_eq!(drain_all(&mut s).len(), 2);
    assert_eq!(s.errors(), 0);

    // A Cluster behind the Void is still the title.
    let block = el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 9]);
    let body = [uint(ebml::CLUSTER_TIMESTAMP, 0), block].concat();
    let bytes = [whole, void, el(ebml::CLUSTER, &body)].concat();
    assert_eq!(drain_all(&mut open(bytes)).len(), 3);
}

#[test]
fn a_second_file_after_the_segment_is_reported() {
    let (whole, _) = sized_segment(true);
    for (copies, want) in [(1, 0), (2, 1)] {
        let mut s = open(whole.repeat(copies));
        let (frames, events) = crate::testlog::capture(|| drain_all(&mut s));
        assert_eq!(frames.len(), 2, "{copies}");
        assert_eq!(s.errors(), 0, "{copies}");
        let warns = events_with(&events, "bytes after its Segment");
        assert_eq!(warns.len(), want, "{copies}");
    }
}

#[test]
fn an_unstated_channel_count_of_our_own_file_is_unknown() {
    use crate::disc::AudioChannels;
    for (app, want) in [
        ("freemkv 1.9.0", AudioChannels::Unknown),
        ("libmatroska", AudioChannels::Mono),
    ] {
        let mut bytes = el(ebml::EBML, &[]);
        ebml::write_id(&mut bytes, ebml::SEGMENT).unwrap();
        ebml::write_unknown_size(&mut bytes).unwrap();
        bytes.extend(el(ebml::INFO, &string(ebml::MUXING_APP, app)));
        let track = entry(1, 2, ebml::CODEC_EAC3, &[]);
        bytes.extend(el(ebml::TRACKS, &track));
        match &open(bytes).info().streams[0] {
            Stream::Audio(a) => assert_eq!(a.channels, want, "{app}"),
            other => panic!("expected audio, got {other:?}"),
        }
    }
}

// Frames that are refused stop being inflated once the file has used its share.
#[test]
fn refused_frames_share_one_budget_per_file() {
    let mut block = vec![0x81, 0x00, 0x00, 0x80];
    block.extend(zlib(&vec![0u8; MAX_BLOCK_SIZE as usize + 1]));
    let enc = encodings(&compression(None, &[]));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[&block[..]; 6]),
    );
    let mut s = open(bytes);
    INFLATED_BYTES.with(|c| c.set(0));
    assert!(drain_all(&mut s).is_empty());
    assert_eq!(s.errors(), 6);
    let inflated = INFLATED_BYTES.with(|c| c.get());
    assert!(inflated <= 192 << 20, "{inflated}");
}

// A cut before the first frame is a damaged file, never an empty title to skip.
#[test]
fn a_source_cut_before_its_first_frame_is_invalid() {
    let (whole, _) = sized_segment(true);
    let cluster_id = [0x1F, 0x43, 0xB6, 0x75];
    let at = whole.windows(4).position(|w| w == cluster_id).unwrap();
    for cut in [at, at + 2] {
        let mut s = open(whole[..cut].to_vec());
        let e = s.read().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some(crate::error::E_MKV_SOURCE_INVALID),
            "cut {cut}"
        );
        assert!(!crate::error::is_skippable_title_stub(&e));
        assert_eq!(s.errors(), 1, "cut {cut}");
        assert!(s.read().unwrap().is_none(), "cut {cut}");
    }
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &[]));
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 0);
}

// A Xiph lace declaring 200 bytes for its first frame, with 4 in all.
const BAD_LACE: [u8; 10] = [0x81, 0, 0, 0x82, 0x01, 0xC8, 0xAA, 0xBB, 0xCC, 0xDD];

#[test]
fn a_file_whose_only_block_is_dropped_is_invalid() {
    let cluster = cluster_of(&[&BAD_LACE]);
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
    let e = s.read().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_SOURCE_INVALID)
    );
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 1);
}

#[test]
fn a_damaged_block_group_costs_only_itself() {
    let block = el(ebml::BLOCK, &[0x81, 0, 0, 0, 0x42]);
    let nine = [0u8; 9];
    let groups = [
        [block.clone(), el(ebml::BLOCK_DURATION, &nine)].concat(),
        [block.clone(), el(ebml::DISCARD_PADDING, &nine)].concat(),
        // A child running past the group, one of unknown size, a zero ID byte.
        [block.clone(), vec![0xEC, 0x85]].concat(),
        [block.clone(), vec![0xEC, 0xFF]].concat(),
        [block, vec![0x00]].concat(),
        // Only a child header cut off by the group's end.
        vec![0x9B],
    ];
    for (i, body) in groups.iter().enumerate() {
        let mut cluster = cluster_of(&[&[0x81, 0, 0, 0x80, 0x11]]);
        cluster.extend(el(ebml::BLOCK_GROUP, body));
        cluster.extend(el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 0x22]));
        let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
        let frames = drain_all(&mut s);
        let payloads: Vec<&[u8]> = frames.iter().map(|f| f.data.as_slice()).collect();
        assert_eq!(payloads, [[0x11], [0x22]], "group {i}");
        let lost = (s.errors(), s.lost_bytes());
        assert_eq!(lost, (1, body.len() as u64), "group {i}");
    }
}

#[test]
fn a_bad_lace_in_a_block_group_is_counted_once() {
    let body = [
        el(ebml::BLOCK, &BAD_LACE),
        el(ebml::BLOCK_ADDITIONS, &[0; 4]),
    ]
    .concat();
    let mut cluster = cluster_of(&[]);
    cluster.extend(el(ebml::BLOCK_GROUP, &body));
    cluster.extend(el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 0x22]));
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
    let frames = drain_all(&mut s);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, [0x22]);
    assert_eq!((s.errors(), s.lost_bytes()), (1, body.len() as u64));
}

#[test]
fn text_that_is_not_utf8_is_left_out_not_fatal() {
    let mut bytes = el(ebml::EBML, &[]);
    ebml::write_id(&mut bytes, ebml::SEGMENT).unwrap();
    ebml::write_unknown_size(&mut bytes).unwrap();
    bytes.extend(el(ebml::INFO, &el(ebml::TITLE, b"Caf\xE9")));
    let name = el(ebml::TRACK_NAME, b"Fran\xE7ais");
    bytes.extend(el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &name)));
    bytes.extend(cluster_of(&[&[0x81, 0, 0, 0x80, 1]]));

    let file = Cursor::new(bytes.clone());
    let (opened, events) = crate::testlog::capture(|| MkvStream::open(file));
    let mut s = opened.expect("opens");
    assert_eq!(events_with(&events, "is not UTF-8").len(), 2);
    match &s.info().streams[0] {
        Stream::Audio(a) => assert_eq!(a.label.to_string(), ""),
        other => panic!("expected audio, got {other:?}"),
    }
    let probe = probe_mkv(Cursor::new(bytes)).expect("probes");
    assert_eq!(probe.title, None);
    assert_eq!(drain_all(&mut s).len(), 1);
    assert_eq!(s.errors(), 0);
}

#[test]
fn control_characters_in_mkv_text_are_escaped() {
    let hostile = "\u{1b}]0;x\u{7}";
    let mut bytes = el(ebml::EBML, &[]);
    ebml::write_id(&mut bytes, ebml::SEGMENT).unwrap();
    ebml::write_unknown_size(&mut bytes).unwrap();
    let info = [
        string(ebml::TITLE, hostile),
        string(ebml::MUXING_APP, hostile),
    ]
    .concat();
    bytes.extend(el(ebml::INFO, &info));
    let tracks = [
        entry(1, 2, ebml::CODEC_AC3, &string(ebml::TRACK_NAME, hostile)),
        entry(2, 2, hostile, &[]),
        entry(3, 2, ebml::CODEC_AC3, &string(ebml::TRACK_NAME, "Français")),
    ]
    .concat();
    bytes.extend(el(ebml::TRACKS, &tracks));
    let display = el(ebml::CHAPTER_DISPLAY, &string(ebml::CHAP_STRING, hostile));
    let edition = el(ebml::EDITION_ENTRY, &el(ebml::CHAPTER_ATOM, &display));
    bytes.extend(el(ebml::CHAPTERS, &edition));

    let s = open(bytes.clone());
    let info = s.info();
    let labels: Vec<String> = info
        .streams
        .iter()
        .map(|s| match s {
            Stream::Audio(a) => a.label.to_string(),
            other => panic!("expected audio, got {other:?}"),
        })
        .collect();
    assert_eq!(labels[2], "Français");
    let probe = probe_mkv(Cursor::new(bytes)).expect("probes");
    let texts = [
        info.playlist.clone(),
        info.chapters[0].name.clone(),
        labels[0].clone(),
        probe.title.expect("title"),
        probe.muxing_app.expect("app"),
        probe.tracks[1].codec_id.clone(),
    ];
    for text in &texts {
        assert!(!text.chars().any(char::is_control), "{text:?}");
    }
}

// Frames that inflate far past what they yield are charged for the difference.
#[test]
fn frames_that_inflate_for_nothing_share_the_budget() {
    let list = [
        encoding(0, 0, &[]),
        encoding(1, 0, &[]),
        encoding(2, 0, &[]),
    ]
    .concat();
    let enc = el(CONTENT_ENCODINGS, &list);
    let mut mid = zlib(b"x");
    mid.resize(mid.len() + (32 << 20), 0);
    let mut block = vec![0x81, 0x00, 0x00, 0x80];
    block.extend(zlib(&zlib(&mid)));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[&block[..]; 12]),
    );
    let mut s = open(bytes);
    INFLATED_BYTES.with(|c| c.set(0));
    drain_all(&mut s);
    let inflated = INFLATED_BYTES.with(|c| c.get());
    assert!(inflated <= 192 << 20, "{inflated}");
    assert_eq!(s.errors(), 8);
}

#[test]
fn a_zlib_stream_cut_before_its_end_is_refused() {
    let z = zlib(&[7u8; 5000]);
    for n in 1..=6 {
        assert!(inflate_capped(&z[..z.len() - n], 1 << 20).is_err(), "{n}");
    }
    assert!(inflate_capped(&z, 1 << 20).is_ok());
}

// A group whose size is short ends inside its Block: what follows there is payload.
#[test]
fn a_damaged_group_with_a_wrong_size_is_an_error() {
    let block = [0x81, 0, 0, 0, 0x42, 0x42, 0x84, 0, 0, 0, 0];
    let mut group = el(ebml::BLOCK_GROUP, &el(ebml::BLOCK, &block));
    assert_eq!(group[1], 0x8D);
    group[1] = 0x86;
    let mut cluster = cluster_of(&[&[0x81, 0, 0, 0x80, 0x11]]);
    cluster.extend(group);
    cluster.extend(el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 0x22]));
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
    assert_eq!(s.read().unwrap().expect("a frame").data, [0x11]);
    let e = s.read().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_SOURCE_INVALID)
    );
}

// A block that runs past its Cluster has a wrong size: its end is no place to go on from.
#[test]
fn a_bad_lace_past_its_cluster_is_an_error() {
    let good = el(ebml::SIMPLE_BLOCK, &[0x81, 0, 0, 0x80, 0x22]);
    let next = el(
        ebml::CLUSTER,
        &[uint(ebml::CLUSTER_TIMESTAMP, 1000), good.clone()].concat(),
    );
    let swallowed = &next[..next.len() - good.len()];
    let lace = el(ebml::SIMPLE_BLOCK, &[&BAD_LACE[..], swallowed].concat());
    let inside = lace[..lace.len() - swallowed.len()].to_vec();
    let body = [uint(ebml::CLUSTER_TIMESTAMP, 0), good, inside].concat();
    let cluster = [el(ebml::CLUSTER, &body), next].concat();
    let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
    assert!(s.read().unwrap().is_some());
    let e = s.read().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_LACING_INVALID)
    );
}

#[test]
fn dts_hd_without_our_name_is_recognised() {
    use crate::mux::codec::dts::tests::dts_au;
    let core_and_exss = dts_au(9, 1, false, Some(8));
    let lossless = [core_and_exss.clone(), vec![0x41, 0xA2, 0x95, 0x47]].concat();
    for (au, want) in [
        (lossless, Codec::DtsHdMa),
        (core_and_exss, Codec::DtsHdHr),
        (dts_au(9, 1, false, None), Codec::Dts),
    ] {
        let blocks: Vec<Vec<u8>> = (0..3u8)
            .map(|ts| [vec![0x81, 0, ts, 0x80], au.clone()].concat())
            .collect();
        let blocks: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        let bytes = mkv(&[entry(1, 2, ebml::CODEC_DTS, &[])], &cluster_of(&blocks));
        let mut s = open(bytes);
        match &s.info().streams[0] {
            Stream::Audio(a) => assert_eq!(a.codec, want),
            other => panic!("expected audio, got {other:?}"),
        }
        let frames = drain_all(&mut s);
        let times: Vec<i64> = frames.iter().map(|f| f.pts).collect();
        assert_eq!(times, [0, 1_000_000, 2_000_000], "{want:?}");
        assert!(frames.iter().all(|f| f.data == au), "{want:?}");
    }
}

#[test]
fn an_unreadable_language_tag_is_not_english() {
    let bad = el(LANGUAGE_BCP47, &[0xFF, 0xFE]);
    assert_eq!(audio_language(&bad), "und");
    let german = string(ebml::LANGUAGE, "ger");
    let both = [german.clone(), bad].concat();
    assert_eq!(audio_language(&both), audio_language(&german));
}

#[test]
fn a_lace_without_durations_is_warned_about_once() {
    let first = xiph_laced(&[1; 8], &[2; 8]);
    let second = xiph_laced(&[3; 8], &[4; 8]);
    let bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &[])],
        &cluster_of(&[&first, &second]),
    );
    let (frames, events) = crate::testlog::capture(|| drain_all(&mut open(bytes)));
    assert_eq!(frames.len(), 4);
    assert_eq!(events_with(&events, "laced Block").len(), 1, "{events:?}");
}

// RFC 9559 12: an ISO 639-2 code may carry a country, which matches no language whole.
#[test]
fn a_country_after_the_language_code_is_left_off() {
    assert_eq!(audio_language(&string(ebml::LANGUAGE, "fre-ca")), "fre");
    assert_eq!(audio_language(&string(ebml::LANGUAGE, "eng")), "eng");
}

// A cut met while `open` reads ahead for a DTS variant or a PCM depth: the frames ahead
// of it are good, so the read reports it after them.
#[test]
fn a_fault_met_while_probing_ends_the_read_not_the_open() {
    for probed in [ebml::CODEC_DTS, ebml::CODEC_PCM_LE] {
        let sound: &[u8] = &[0x83, 0, 0, 0x80, 0xAB];
        let video = [vec![0x81, 0, 0, 0x80], vec![7; 64]].concat();
        let mut bytes = mkv(
            &[
                entry(1, 1, ebml::CODEC_H264, &[]),
                entry(2, 2, probed, &[]),
                entry(3, 2, ebml::CODEC_AC3, &[]),
            ],
            &cluster_of(&[sound, video.as_slice()]),
        );
        bytes.truncate(bytes.len() - 32);
        let mut s = MkvStream::open(Cursor::new(bytes))
            .unwrap_or_else(|e| panic!("{probed}: open failed: {e}"));
        let first = s.read().unwrap().expect("the frame ahead of the cut");
        assert_eq!(first.data, [0xAB], "{probed}");
        let e = s.read().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some(crate::error::E_MKV_SOURCE_INVALID),
            "{probed}"
        );
    }
}

// Frames read and dropped one by one, so a large total is never held at once.
fn count_frames(s: &mut MkvStream) -> usize {
    std::iter::from_fn(|| s.read().expect("no read error")).count()
}

// A stripped header that is itself zlib data inflates to a full block from no payload at
// all: what no block bytes paid for is bounded per file.
#[test]
fn a_stripped_header_that_inflates_is_bounded() {
    let prefix = zlib(&vec![0u8; 1 << 20]);
    let list = [encoding(0, 0, &[]), encoding(1, 3, &prefix)].concat();
    let enc = el(CONTENT_ENCODINGS, &list);
    let block: &[u8] = &[0x81, 0, 0, 0x80];
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[block; 200]),
    );
    let mut s = open(bytes);
    INFLATED_BYTES.with(|c| c.set(0));
    count_frames(&mut s);
    let inflated = INFLATED_BYTES.with(|c| c.get());
    assert!(inflated <= 130 << 20, "{inflated}");
    assert!(s.errors() > 0);
}

// Plain zlib never inflates past what its own bytes can give, however well it compresses.
#[test]
fn highly_compressed_frames_are_all_kept() {
    let enc = encodings(&compression(None, &[]));
    let mut block = vec![0x81, 0x00, 0x00, 0x80];
    block.extend(zlib(&vec![0u8; 4 << 20]));
    let bytes = mkv(
        &[entry(1, 17, ebml::CODEC_VOBSUB, &enc)],
        &cluster_of(&[&block[..]; 40]),
    );
    let mut s = open(bytes);
    assert_eq!(count_frames(&mut s), 40);
    assert_eq!(s.errors(), 0);
}

// A sized Cluster of `children`.
fn sized_cluster_of(children: &[Vec<u8>]) -> Vec<u8> {
    el(ebml::CLUSTER, &children.concat())
}

fn at_time(ticks: u64) -> Vec<u8> {
    uint(ebml::CLUSTER_TIMESTAMP, ticks)
}

// A 5-byte AC-3 block `rel` ticks into its Cluster.
fn block_at(rel: u8) -> Vec<u8> {
    el(ebml::SIMPLE_BLOCK, &[0x81, 0x00, rel, 0x80, 0xAB])
}

fn group_at(rel: u8) -> Vec<u8> {
    let block = el(ebml::BLOCK, &[0x81, 0x00, rel, 0x00, 0xAB]);
    el(ebml::BLOCK_GROUP, &block)
}

fn ac3_clusters(clusters: &[Vec<u8>]) -> MkvStream {
    open(mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &[])],
        &clusters.concat(),
    ))
}

fn pts_ms(frames: &[crate::pes::PesFrame]) -> Vec<i64> {
    frames.iter().map(|f| f.pts / 1_000_000).collect()
}

// A Cluster whose Timestamp ID is damaged has no known time: its blocks are counted, not
// given the time of the Cluster before.
#[test]
fn blocks_of_a_cluster_without_a_time_are_counted_not_restamped() {
    let mut s = ac3_clusters(&[
        sized_cluster_of(&[at_time(1000), block_at(0)]),
        sized_cluster_of(&[el(0xE6, &[0x07, 0xD0]), block_at(0), block_at(10)]),
        sized_cluster_of(&[at_time(3000), block_at(0)]),
    ]);
    assert_eq!(pts_ms(&drain_all(&mut s)), [1000, 3000]);
    assert_eq!((s.errors(), s.lost_bytes()), (2, 10));
}

// RFC 9559 5.1.3.1: the Timestamp SHOULD come first, so a block ahead of it is legal.
#[test]
fn a_block_ahead_of_its_clusters_time_waits_for_it() {
    let late = sized_cluster_of(&[block_at(5), at_time(2000), block_at(10)]);
    let mut s = ac3_clusters(&[
        sized_cluster_of(&[at_time(1000), block_at(0)]),
        late.clone(),
    ]);
    assert_eq!(pts_ms(&drain_all(&mut s)), [1000, 2005, 2010]);
    assert_eq!(s.errors(), 0);
    // In the first Cluster there is no earlier time to mistake for its own: it counts from 0.
    let mut s = ac3_clusters(&[late]);
    assert_eq!(pts_ms(&drain_all(&mut s)), [5, 2010]);
    assert_eq!(s.errors(), 0);
}

#[test]
fn a_block_group_ahead_of_its_clusters_time_waits_for_it() {
    let mut s = ac3_clusters(&[
        sized_cluster_of(&[at_time(1000), group_at(0)]),
        sized_cluster_of(&[group_at(5), at_time(2000), group_at(10)]),
    ]);
    assert_eq!(pts_ms(&drain_all(&mut s)), [1000, 2005, 2010]);
    assert_eq!(s.errors(), 0);
}

#[test]
fn a_last_cluster_without_a_time_is_counted_once() {
    let mut s = ac3_clusters(&[
        sized_cluster_of(&[at_time(1000), block_at(0)]),
        sized_cluster_of(&[block_at(10)]),
    ]);
    assert_eq!(pts_ms(&drain_all(&mut s)), [1000]);
    assert_eq!((s.errors(), s.lost_bytes()), (1, 5));
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 1);
}

// An element of unknown ID may be a block with a damaged ID: skipping it is said.
#[test]
fn an_element_of_unknown_id_leaves_a_trace() {
    let block: &[u8] = &[0x81, 0, 0, 0x80, 1];
    let read = |between: &[Vec<u8>]| {
        let mut cluster = cluster_of(&[block]);
        cluster.extend(between.concat());
        cluster.extend(el(ebml::SIMPLE_BLOCK, block));
        let mut s = open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], &cluster));
        let (frames, events) = crate::testlog::capture(|| drain_all(&mut s));
        assert_eq!((frames.len(), s.errors()), (2, 0));
        events_with(&events, "unknown ID")
            .iter()
            .filter(|e| e.level == tracing::Level::WARN)
            .count()
    };
    let unknown = el(0xA2, &[0; 4]);
    assert_eq!(read(&[unknown.clone(), unknown]), 1);
    let expected = [
        el(ebml::VOID, &[0; 4]),
        el(ebml::CRC_32, &[0; 4]),
        el(ebml::PREV_SIZE, &[1]),
        el(ebml::POSITION, &[1]),
    ];
    assert_eq!(read(&expected), 0);
}
