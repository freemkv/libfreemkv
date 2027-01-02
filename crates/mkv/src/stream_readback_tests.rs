use super::content_encoding::{
    CONTENT_ENCODING_ORDER, Decode, Encodings, INFLATED_BYTES, MAX_CONTENT_ENCODINGS,
    inflate_capped, parse_content_encodings,
};
use super::ebml_read::{MAX_BLOCK_SIZE, MAX_CODEC_PRIVATE};
use super::header::parse_chapters;
use super::pcm_infer::PROBE_MAX_FRAMES;
use super::tests::{drain, el, entry, mkv, open, string, uint, unsized_el};
use super::track::{LANGUAGE_BCP47, MAX_TRACK_ENTRIES};
use super::video::{
    DISPLAY_UNIT_UNKNOWN, PIXEL_CROP_BOTTOM, PIXEL_CROP_TOP, VideoMeta, frame_rate_from_ns,
};
use super::*;
use crate::Error;
use crate::error::held;
use crate::testlog::{CapturedEvent, capture};
use packetizer::FrameSource as _;
use std::io::Cursor;

const DISPLAY_UNIT: u32 = 0x54B2;
// ContentEncodings (RFC 9559 5.1.4.1.31): header stripping and zlib are undone on read.
const CONTENT_ENCODINGS: u32 = 0x6D80;
const CONTENT_ENCODING: u32 = 0x6240;
const CONTENT_ENCODING_SCOPE: u32 = 0x5032;
const CONTENT_ENCODING_TYPE: u32 = 0x5033;
const CONTENT_COMPRESSION: u32 = 0x5034;
const CONTENT_COMP_ALGO: u32 = 0x4254;
const CONTENT_COMP_SETTINGS: u32 = 0x4255;
const CONTENT_ENCRYPTION: u32 = 0x5035;

fn header(id: u32, size: u64) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_id(&mut v, id).unwrap();
    ebml::write_size(&mut v, size).unwrap();
    v
}

// A file whose Segment has no size.
fn segment(children: &[Vec<u8>]) -> Vec<u8> {
    let segment = unsized_el(ebml::SEGMENT, &children.concat());
    [el(ebml::EBML, &[]), segment].concat()
}

fn at_time(ticks: u64) -> Vec<u8> {
    uint(ebml::CLUSTER_TIMESTAMP, ticks)
}

// A Cluster without a size, at time 0.
fn cluster(children: &[Vec<u8>]) -> Vec<u8> {
    unsized_el(ebml::CLUSTER, &[at_time(0), children.concat()].concat())
}

fn sized_cluster(children: &[Vec<u8>]) -> Vec<u8> {
    el(ebml::CLUSTER, &children.concat())
}

// A SimpleBlock of track 1, `rel` ticks into its Cluster.
fn block_at(rel: u8, payload: &[u8]) -> Vec<u8> {
    el(
        ebml::SIMPLE_BLOCK,
        &[&[0x81, 0, rel, 0x80][..], payload].concat(),
    )
}

fn block(payload: &[u8]) -> Vec<u8> {
    block_at(0, payload)
}

// A SimpleBlock of these bytes, its own header included.
fn raw_block(body: &[u8]) -> Vec<u8> {
    el(ebml::SIMPLE_BLOCK, body)
}

fn group(children: &[Vec<u8>]) -> Vec<u8> {
    el(ebml::BLOCK_GROUP, &children.concat())
}

// A BlockGroup of track `num` with BlockAdditions.
fn group_with_additions(num: u8) -> Vec<u8> {
    group(&[
        el(ebml::BLOCK, &[0x80 | num, 0, 0, 0, 0xDE]),
        el(ebml::BLOCK_ADDITIONS, &[0; 4]),
    ])
}

// A file of one AC-3 track.
fn ac3(cluster: &[u8]) -> MkvStream {
    open(mkv(&[entry(1, 2, ebml::CODEC_AC3, &[])], cluster))
}

fn ac3_with(extra: &[u8]) -> MkvStream {
    open(mkv(&[entry(1, 2, ebml::CODEC_AC3, extra)], &[]))
}

// A file of one VobSub track.
fn vobsub(encodings: &[u8], cluster: &[u8]) -> MkvStream {
    open(mkv(&[entry(1, 17, ebml::CODEC_VOBSUB, encodings)], cluster))
}

// The stream of an H.264 track with these Video children and other TrackEntry children.
fn video(children: &[u8], extra: &[u8]) -> VideoStream {
    let body = [&el(ebml::VIDEO, children)[..], extra].concat();
    let s = open(mkv(&[entry(1, 1, ebml::CODEC_H264, &body)], &[]));
    match &s.info().streams[0] {
        Stream::Video(v) => v.clone(),
        other => panic!("expected video, got {other:?}"),
    }
}

fn dims(w: u64, h: u64) -> Vec<u8> {
    [uint(ebml::PIXEL_WIDTH, w), uint(ebml::PIXEL_HEIGHT, h)].concat()
}

fn audio(s: &MkvStream) -> &AudioStream {
    match &s.info().streams[0] {
        Stream::Audio(a) => a,
        other => panic!("expected audio, got {other:?}"),
    }
}

fn payloads(s: &mut MkvStream) -> Vec<Vec<u8>> {
    drain(s).into_iter().map(|f| f.data).collect()
}

fn lost(s: &MkvStream) -> (u64, u64) {
    (s.errors(), s.lost_bytes())
}

fn read_error(s: &mut MkvStream) -> Option<Error> {
    held(&s.read().unwrap_err())
}

// How many warnings say `text`.
fn warned(events: &[CapturedEvent], text: &str) -> usize {
    events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains(text))
        .count()
}

fn compression(algo: Option<u64>, settings: &[u8]) -> Vec<u8> {
    let mut body = algo.map_or_else(Vec::new, |a| uint(CONTENT_COMP_ALGO, a));
    if !settings.is_empty() {
        body.extend(el(CONTENT_COMP_SETTINGS, settings));
    }
    el(CONTENT_COMPRESSION, &body)
}

fn encoding(order: u64, algo: u64, settings: &[u8]) -> Vec<u8> {
    let order = uint(CONTENT_ENCODING_ORDER, order);
    let body = [order, compression(Some(algo), settings)].concat();
    el(CONTENT_ENCODING, &body)
}

// ContentEncodings of one encoding with these children.
fn encodings(children: &[Vec<u8>]) -> Vec<u8> {
    el(CONTENT_ENCODINGS, &el(CONTENT_ENCODING, &children.concat()))
}

// Zlib is the default algorithm.
fn zlib_encodings() -> Vec<u8> {
    encodings(&[compression(None, &[])])
}

fn zlib(data: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

const BAD_ZLIB: [u8; 5] = [0x78, 0x9C, 0xFF, 0xFF, 0xFF];

// TrackEntry children: a CodecPrivate under zlib of this ContentEncodingScope.
fn zlib_private(scope: u64, private: &[u8]) -> Vec<u8> {
    let scope = uint(CONTENT_ENCODING_SCOPE, scope);
    let enc = encodings(&[scope, compression(Some(0), &[])]);
    [enc, el(ebml::CODEC_PRIVATE, private)].concat()
}

// EditionFlagDefault is written by its registered ID.
#[test]
fn the_first_default_edition_wins() {
    let edition = |flag: Option<u64>, name: &str| {
        let display = el(ebml::CHAPTER_DISPLAY, &string(ebml::CHAP_STRING, name));
        let flag = flag.map_or_else(Vec::new, |f| uint(0x45DB, f));
        let atom = el(ebml::CHAPTER_ATOM, &display);
        el(ebml::EDITION_ENTRY, &[flag, atom].concat())
    };
    let unflagged_first = [edition(None, "first"), edition(Some(1), "second")].concat();
    let two_defaults = [
        edition(Some(0), "first"),
        edition(Some(1), "second"),
        edition(Some(1), "third"),
        edition(Some(0), "fourth"),
    ]
    .concat();
    for body in [unflagged_first, two_defaults] {
        let chapters = parse_chapters(&body).unwrap();
        assert_eq!(chapters.len(), 1);
        assert_eq!(chapters[0].name, "second");
    }
}

fn parse_encodings(list: &[Vec<u8>]) -> io::Result<Encodings> {
    let body = list.concat();
    parse_content_encodings(&mut Cursor::new(&body), body.len() as u64)
}

#[test]
fn content_encodings_decode_highest_order_first() {
    let enc = parse_encodings(&[encoding(0, 0, &[]), encoding(1, 3, b"AB")]).unwrap();
    assert_eq!(enc.frames, [Decode::Prefix(b"AB".to_vec()), Decode::Zlib]);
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
fn the_display_shape_survives_remux() {
    let display = |w, h| [uint(ebml::DISPLAY_WIDTH, w), uint(ebml::DISPLAY_HEIGHT, h)].concat();
    for (children, want) in [
        // 2.4:1, on the 1080 lines of its resolution.
        (dims(1920, 800), (2592, 1080)),
        ([dims(720, 576), display(1024, 576)].concat(), (1024, 576)),
        // DisplayUnit 3: the display size is a ratio.
        (
            [dims(720, 480), display(4, 3), uint(DISPLAY_UNIT, 3)].concat(),
            (640, 480),
        ),
    ] {
        let t = MkvTrack::video(&video(&children, &[]));
        assert_eq!((t.display_width, t.display_height), want);
    }
}

#[test]
fn square_pixels_declare_no_display_aspect_cropped_or_not() {
    let crop = [uint(PIXEL_CROP_TOP, 140), uint(PIXEL_CROP_BOTTOM, 140)].concat();
    for crop in [Vec::new(), crop] {
        let v = video(&[dims(1920, 1080), crop].concat(), &[]);
        assert_eq!(v.display_aspect, None);
    }
}

// 1088 is 1080 lines in whole macroblocks.
#[test]
fn the_coded_size_and_scan_type_give_the_resolution() {
    for (w, h, flag, want) in [
        (720, 576, Some(1), Resolution::R576i),
        (720, 480, Some(1), Resolution::R480i),
        (1920, 1080, Some(1), Resolution::R1080i),
        (1920, 1080, Some(2), Resolution::R1080p),
        (1920, 1080, None, Resolution::R1080p),
        (1920, 1088, None, Resolution::R1080p),
        // Not cut down to the 1080 of its low 32 bits.
        (1920, (1 << 32) + 1080, None, Resolution::R4320p),
    ] {
        let flag_el = flag.map_or_else(Vec::new, |f| uint(ebml::FLAG_INTERLACED, f));
        let v = video(&[dims(w, h), flag_el].concat(), &[]);
        assert_eq!(v.resolution, want);
        assert_eq!(MkvTrack::video(&v).interlaced, flag == Some(1), "{want:?}");
    }
}

#[test]
fn a_video_track_without_a_height_is_reported() {
    let (_, events) = capture(|| video(&[], &[]));
    assert_eq!(warned(&events, "no PixelHeight"), 1);
}

#[test]
fn hdr_colour_is_read_back_and_rewritten() {
    for (transfer, hdr) in [(16u8, HdrFormat::Hdr10), (18, HdrFormat::Hlg)] {
        let colour = [
            uint(ebml::MATRIX_COEFFICIENTS, 9),
            uint(ebml::TRANSFER_CHARACTERISTICS, u64::from(transfer)),
            uint(ebml::PRIMARIES, 9),
            uint(ebml::RANGE, 1),
        ]
        .concat();
        let colour = el(ebml::COLOUR, &colour);
        let v = video(&[dims(3840, 2160), colour].concat(), &[]);
        let want = MeasuredCicp {
            matrix: 9,
            transfer,
            primaries: 9,
            range: 1,
        };
        assert_eq!(v.measured_cicp, Some(want));
        assert_eq!(v.hdr, hdr);
        assert_eq!(v.color_space, ColorSpace::Bt2020);
        assert_eq!(titles::cicp::cicp_for_video(&v), (9, transfer, 9, 1));
    }
}

#[test]
fn no_colour_element_measures_nothing() {
    let v = video(&dims(1920, 1080), &[]);
    assert_eq!(v.measured_cicp, None);
    assert_eq!(v.hdr, HdrFormat::Sdr);
    assert_eq!(v.color_space, ColorSpace::Unknown);
    assert_eq!(titles::cicp::cicp_for_video(&v), (2, 2, 2, 1));
}

#[test]
fn container_hdr10_values_are_reported_as_not_carried() {
    let colour = el(ebml::COLOUR, &uint(ebml::MAX_CLL, 1000));
    let children = [dims(3840, 2160), colour].concat();
    let (_, events) = capture(|| video(&children, &[]));
    let said = events
        .iter()
        .filter(|e| e.message().contains("not carried"));
    assert_eq!(said.count(), 1);
}

#[test]
fn a_frame_rate_matches_only_within_a_hundredth_of_a_percent() {
    for (ns, want) in [
        (41_708_333, FrameRate::F23_976),
        (41_666_667, FrameRate::F24),
        (33_366_667, FrameRate::F29_97),
        (33_333_333, FrameRate::F30),
        (16_683_350, FrameRate::F59_94),
        (16_666_667, FrameRate::F60),
        (12_345_678, FrameRate::Unknown),
    ] {
        assert_eq!(frame_rate_from_ns(ns), want, "{ns} ns");
    }
}

#[test]
fn default_duration_is_read_back_as_the_frame_rate() {
    for (ns, rate) in [
        (41_708_333, FrameRate::F23_976),
        (40_000_000, FrameRate::F25),
        (16_683_333, FrameRate::F59_94),
    ] {
        let v = video(&dims(1920, 1080), &uint(ebml::DEFAULT_DURATION, ns));
        assert_eq!(v.frame_rate, rate, "{ns} ns");
        assert_eq!(MkvTrack::video(&v).default_duration_ns, ns);
    }
}

#[test]
fn a_dolby_vision_mapping_survives_remux() {
    // The last bit of `bl_byte` says whether the track holds the base layer.
    let read = |bl_byte: u8| {
        let mut record = [0; 24];
        record[..5].copy_from_slice(&[0x01, 0x00, 0x0E, bl_byte, 0x60]);
        let mapping = [
            uint(ebml::BLOCK_ADD_ID_TYPE, 0x6476_6343),
            el(ebml::BLOCK_ADD_ID_EXTRA_DATA, &record),
        ]
        .concat();
        let v = video(
            &dims(1920, 1080),
            &el(ebml::BLOCK_ADDITION_MAPPING, &mapping),
        );
        assert_eq!(v.hdr, HdrFormat::DolbyVision);
        v
    };
    let v = read(0x36);
    assert!(v.secondary, "a record without a base layer is the EL");
    let written = MkvTrack::video(&v).dv_config.unwrap();
    assert_eq!(written[..5], [0x01, 0x00, 0x0E, 0x36, 0x60]);
    assert!(!read(0x37).secondary);

    let truncated = el(ebml::BLOCK_ADDITION_MAPPING, &[0x41]);
    let v = video(&dims(1920, 1080), &truncated);
    assert_eq!(v.hdr, HdrFormat::Sdr);
}

#[test]
fn encoded_frames_are_undone() {
    let strip = encodings(&[compression(Some(3), &[0x0B, 0x77])]);
    let bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &strip)],
        &cluster(&[block(&[0x11, 0x22])]),
    );
    assert_eq!(payloads(&mut open(bytes)), [[0x0B, 0x77, 0x11, 0x22]]);

    let packet = b"a vobsub packet, repeated repeated repeated".to_vec();
    let mut s = vobsub(&zlib_encodings(), &cluster(&[block(&zlib(&packet))]));
    assert_eq!(payloads(&mut s), [packet]);
}

#[test]
fn a_zlib_scoped_codec_private_is_inflated() {
    let idx = b"size: 720x480\npalette: 000000".to_vec();
    let extra = zlib_private(3, &zlib(&idx));
    assert_eq!(vobsub(&extra, &[]).codec_private(0), Some(idx));
}

#[test]
fn a_corrupt_compressed_codec_private_drops_the_track_not_the_file() {
    let extra = zlib_private(2, &[0x78, 0x9C, 0xFF]);
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(2, 17, ebml::CODEC_VOBSUB, &extra),
    ];
    let bytes = mkv(&entries, &[]);
    let p = probe_mkv(&bytes[..]).expect("probe still works");
    assert_eq!(p.tracks.len(), 2);
    assert_eq!(open(bytes).info().streams.len(), 1);
}

// Compressed private data that is refused still uses up what the file may inflate.
#[test]
fn codec_private_bombs_share_one_budget() {
    let bomb = zlib(&vec![0u8; MAX_CODEC_PRIVATE as usize + 1]);
    let small = zlib(b"size: 720x480\npalette: 000000");
    let entries: Vec<_> = (1..)
        .zip([&bomb, &bomb, &bomb, &small])
        .map(|(n, private)| entry(n, 17, ebml::CODEC_VOBSUB, &zlib_private(3, private)))
        .collect();
    assert!(open(mkv(&entries, &[])).info().streams.is_empty());
}

#[test]
fn a_block_of_an_encrypted_track_is_counted_once() {
    let enc = encodings(&[uint(CONTENT_ENCODING_TYPE, 1), el(CONTENT_ENCRYPTION, &[])]);
    let entries = [entry(1, 2, ebml::CODEC_AC3, &enc)];
    for child in [block(&[0xDE, 0xAD]), group_with_additions(1)] {
        let mut s = open(mkv(&entries, &cluster(&[child])));
        assert!(s.info().streams.is_empty(), "no undecodable stream");
        assert!(drain(&mut s).is_empty());
        assert_eq!(s.errors(), 1);
        assert!(s.lost_bytes() > 0);
    }
}

#[test]
fn inflate_refuses_output_past_its_cap_and_a_stream_cut_short() {
    let big = zlib(&[0; 4096]);
    assert!(inflate_capped(&big, 4096).is_ok());
    assert!(inflate_capped(&big, 4095).is_err());

    let z = zlib(&[7; 5000]);
    assert!(inflate_capped(&z, 1 << 20).is_ok());
    for n in 1..=6 {
        assert!(inflate_capped(&z[..z.len() - n], 1 << 20).is_err(), "{n}");
    }
}

#[test]
fn a_corrupt_zlib_frame_is_dropped_and_counted_not_fatal() {
    let good = b"a vobsub packet".to_vec();
    let blocks = cluster(&[block(&BAD_ZLIB), block(&zlib(&good))]);
    let mut s = vobsub(&zlib_encodings(), &blocks);
    assert_eq!(payloads(&mut s), [good]);
    assert_eq!(lost(&s), (1, 5));
}

// A SimpleBlock of track 1 holding `a` and `b` as a Xiph lace.
fn xiph_laced(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut block = vec![0x81, 0x00, 0x00, 0x82, 0x01];
    block.resize(block.len() + a.len() / 255, 0xFF);
    block.push((a.len() % 255) as u8);
    raw_block(&[&block[..], a, b].concat())
}

// The decode cap is one budget per block: otherwise 256 laced frames could hold 256 times
// the cap. A frame past it uses it up; a corrupt one leaves it to the next.
#[test]
fn laced_zlib_frames_share_one_block_budget() {
    let zeros = |n: usize| zlib(&vec![0u8; n]);
    let max = MAX_BLOCK_SIZE as usize;
    let (fits_alone, too_large) = (zeros(max * 5 / 8), zeros(max + 1));
    let good = zlib(b"good");
    for (a, b, frames, errors) in [
        (&fits_alone[..], &fits_alone, 1, 1),
        (&too_large, &good, 0, 2),
        (&BAD_ZLIB, &good, 1, 1),
    ] {
        let mut s = vobsub(&zlib_encodings(), &cluster(&[xiph_laced(a, b)]));
        assert_eq!((drain(&mut s).len(), s.errors()), (frames, errors));
    }
}

// The frames and losses of `n` copies of a VobSub block, and the bytes inflated for them.
fn inflate_all(encodings: &[u8], payload: &[u8], n: usize) -> (usize, u64, usize) {
    let mut s = vobsub(encodings, &cluster(&[block(payload).repeat(n)]));
    INFLATED_BYTES.set(0);
    // Dropped one by one, so a large total is never held at once.
    let frames = std::iter::from_fn(|| s.read().expect("no read error")).count();
    (frames, s.errors(), INFLATED_BYTES.get())
}

// Frames that are refused stop being inflated once the file has used its share.
#[test]
fn refused_frames_share_one_budget_per_file() {
    let bomb = zlib(&vec![0u8; MAX_BLOCK_SIZE as usize + 1]);
    let (frames, errors, inflated) = inflate_all(&zlib_encodings(), &bomb, 6);
    assert_eq!((frames, errors), (0, 6));
    assert!(inflated <= 192 << 20, "{inflated}");
}

// Frames that inflate far past what they yield are charged for the difference.
#[test]
fn frames_that_inflate_for_nothing_share_the_budget() {
    let list = [0, 1, 2].map(|order| encoding(order, 0, &[])).concat();
    let mut mid = zlib(b"x");
    mid.resize(mid.len() + (32 << 20), 0);
    let payload = zlib(&zlib(&mid));
    let (frames, errors, inflated) = inflate_all(&el(CONTENT_ENCODINGS, &list), &payload, 12);
    assert_eq!((frames, errors), (4, 8));
    assert!(inflated <= 192 << 20, "{inflated}");
}

// A stripped header that is itself zlib data inflates to a full block from no payload at
// all: what no block bytes paid for is bounded per file.
#[test]
fn a_stripped_header_that_inflates_is_bounded() {
    let prefix = zlib(&vec![0u8; 1 << 20]);
    let list = [encoding(0, 0, &[]), encoding(1, 3, &prefix)].concat();
    let (_, errors, inflated) = inflate_all(&el(CONTENT_ENCODINGS, &list), &[], 200);
    assert!(inflated <= 130 << 20, "{inflated}");
    assert!(errors > 0);
}

// Plain zlib never inflates past what its own bytes can give, however well it compresses.
#[test]
fn highly_compressed_frames_are_all_kept() {
    let payload = zlib(&vec![0u8; 4 << 20]);
    let (frames, errors, _) = inflate_all(&zlib_encodings(), &payload, 40);
    assert_eq!((frames, errors), (40, 0));
}

// A track `open` reads ahead for, next to a flood of empty blocks of another track.
#[test]
fn the_read_ahead_at_open_stops_at_a_frame_cap() {
    let empty = raw_block(&[0x82, 0x00, 0x00, 0x80]);
    for probed in [ebml::CODEC_PCM_LE, ebml::CODEC_DTS] {
        let entries = [entry(1, 2, probed, &[]), entry(2, 2, ebml::CODEC_AC3, &[])];
        let blocks = cluster(&[empty.repeat(3 * PROBE_MAX_FRAMES)]);
        let s = open(mkv(&entries, &blocks));
        let Mode::Read(rs) = &s.mode else {
            panic!("read mode")
        };
        let buffered = rs.pending.len();
        assert!(buffered <= PROBE_MAX_FRAMES, "{probed}: {buffered} frames");
    }
}

#[test]
fn a_tracks_element_past_the_entry_cap_is_rejected() {
    let read = |n: usize| {
        let entries: Vec<_> = (1..=n as u64).map(|n| entry(n, 99, "X", &[])).collect();
        MkvStream::open(Cursor::new(mkv(&entries, &[])))
    };
    assert!(read(MAX_TRACK_ENTRIES).is_ok());
    assert!(read(MAX_TRACK_ENTRIES + 1).is_err());
}

#[test]
fn a_duplicate_track_number_is_rejected() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(1, 2, ebml::CODEC_DTS, &[]),
    ];
    assert!(MkvStream::open(Cursor::new(mkv(&entries, &[]))).is_err());
}

// Tracks may be written again later in the Segment (RFC 9559 5.1.4).
#[test]
fn a_repeated_tracks_element_is_read_once() {
    let tracks = el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[]));
    let mut s = open(segment(&[
        el(ebml::INFO, &[]),
        tracks.clone(),
        tracks,
        cluster(&[block(&[1])]),
    ]));
    assert_eq!(s.info().streams.len(), 1);
    assert_eq!(drain(&mut s).len(), 1);
}

#[test]
fn a_high_track_number_on_a_dropped_track_type_does_not_fail_the_file() {
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(0x1000, 0x21, "D_WEBVTT/METADATA", &[]),
    ];
    assert_eq!(open(mkv(&entries, &[])).info().streams.len(), 1);
}

#[test]
fn a_large_track_number_opens_with_a_free_pid() {
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(2, 2, ebml::CODEC_AC3, &[]),
        entry(5000, 2, ebml::CODEC_AC3, &[]),
    ];
    let of_5000 = raw_block(&[0x53, 0x88, 0x00, 0x00, 0x80, 0xAB]);
    let mut s = open(mkv(&entries, &cluster(&[of_5000])));
    let pids: Vec<u16> = s.info().streams.iter().map(Stream::pid).collect();
    assert_eq!(pids, [0x1011, 0x1100, 0x1101]);
    let frames = drain(&mut s);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].track, 2);
}

#[test]
fn a_language_is_read_from_either_element() {
    let legacy = |code: &str| string(ebml::LANGUAGE, code);
    let bcp47 = |tag: &str| string(LANGUAGE_BCP47, tag);
    let unreadable = el(LANGUAGE_BCP47, &[0xFF, 0xFE]);
    for (extra, want) in [
        // The Matroska default.
        (vec![], "eng"),
        (legacy("eng"), "eng"),
        // RFC 9559 12: an ISO 639-2 code may carry a country, which no language matches whole.
        (legacy("fre-ca"), "fre"),
        ([legacy("eng"), bcp47("fr-CA")].concat(), "fra"),
        (bcp47("deu"), "deu"),
        (bcp47("x-klingon"), "und"),
        (unreadable.clone(), "und"),
        ([legacy("ger"), unreadable].concat(), "ger"),
    ] {
        assert_eq!(audio(&ac3_with(&extra)).language, want);
    }
}

#[test]
fn a_sampling_frequency_maps_only_to_its_own_standard_rate() {
    for (hz, want) in [
        (48000.0f64, SampleRate::S48),
        (47999.99, SampleRate::S48),
        (44100.0, SampleRate::S44_1),
        (96000.0, SampleRate::S96),
        (64000.0, SampleRate::Unknown),
        (128000.0, SampleRate::Unknown),
        (32000.0, SampleRate::Unknown),
    ] {
        let rate = el(ebml::SAMPLING_FREQUENCY, &hz.to_be_bytes());
        let s = ac3_with(&el(ebml::AUDIO, &rate));
        assert_eq!(audio(&s).sample_rate, want, "{hz}");
    }
}

#[test]
fn an_empty_element_takes_its_default() {
    let extra = [
        el(ebml::FLAG_DEFAULT, &[]),
        el(ebml::AUDIO, &el(ebml::CHANNELS, &[])),
        el(ebml::LANGUAGE, &[]),
    ]
    .concat();
    let s = ac3_with(&extra);
    assert!(s.info().selection_evidence.declared[0].default);
    assert_eq!(audio(&s).channels, AudioChannels::Mono);
    assert_eq!(audio(&s).language, "eng");

    let atom = el(ebml::CHAPTER_ATOM, &el(ebml::CHAPTER_FLAG_ENABLED, &[]));
    let chapters = parse_chapters(&el(ebml::EDITION_ENTRY, &atom)).unwrap();
    assert_eq!(chapters.len(), 1);
}

#[test]
fn an_unstated_channel_count_of_our_own_file_is_unknown() {
    for (app, want) in [
        ("freemkv 1.9.0", AudioChannels::Unknown),
        ("libmatroska", AudioChannels::Mono),
    ] {
        let s = open(segment(&[
            el(ebml::INFO, &string(ebml::MUXING_APP, app)),
            el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_EAC3, &[])),
        ]));
        assert_eq!(audio(&s).channels, want, "{app}");
    }
}

// A track of no stated type cannot be carried: what it holds is missing from the output.
#[test]
fn a_track_without_a_type_is_counted() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(2, 0, ebml::CODEC_AC3, &[]),
        entry(3, 0x12, "S_BUTTONS", &[]),
    ];
    let blocks = [1, 2, 3].map(|n| raw_block(&[0x80 | n, 0, 0, 0x80, 0xAB]));
    let mut s = open(mkv(&entries, &cluster(&blocks)));
    assert_eq!(drain(&mut s).len(), 1);
    assert_eq!(s.errors(), 1);
}

#[test]
fn chapters_behind_the_clusters_are_said() {
    let atom = el(ebml::CHAPTER_ATOM, &el(ebml::CHAPTER_FLAG_ENABLED, &[]));
    let chapters = el(ebml::CHAPTERS, &el(ebml::EDITION_ENTRY, &atom));
    for (front, tail, said) in [
        (vec![], chapters.repeat(3), 1),
        (chapters.clone(), chapters, 0),
        (vec![], vec![], 0),
    ] {
        let children = [front, cluster(&[block(&[1])]), tail].concat();
        let (_, events) = capture(|| drain(&mut ac3(&children)));
        assert_eq!(warned(&events, "chapters"), said);
    }
}

// The blocks that wait for the time of their Cluster are bounded in count and in bytes.
#[test]
fn blocks_wait_for_their_time_in_bounded_memory() {
    const BIG: usize = 4 << 20;
    for (size, count) in [
        (1, MAX_PENDING_FRAMES + 1),
        (BIG, MAX_PENDING_BYTES / BIG + 1),
    ] {
        let early = block_at(0, &vec![0xAB; size]).repeat(count);
        let clusters = [
            sized_cluster(&[at_time(1000), block(&[1])]),
            sized_cluster(&[early, at_time(2000), block(&[2])]),
        ];
        let mut s = ac3(&clusters.concat());
        assert_eq!(payloads(&mut s), [[1], [2]], "{size}");
        assert_eq!(s.errors(), count as u64, "{size}");
    }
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
        let a = audio(&s);
        assert_eq!((a.codec, a.secondary), (want, secondary), "{name:?}");
    }
}

#[test]
fn dts_hd_without_our_name_is_recognised() {
    use packetizer::test_util::dts::dts_au;
    let core_and_exss = dts_au(9, 1, false, Some(8));
    let lossless = [&core_and_exss[..], &[0x41, 0xA2, 0x95, 0x47]].concat();
    // Another writer may have put DTS into a track of our name for DTS-HD.
    let named = string(ebml::TRACK_NAME, "DTS-HD Master Audio 5.1");
    for (au, name, want) in [
        (&lossless, &[][..], Codec::DtsHdMa),
        (&core_and_exss, &[], Codec::DtsHdHr),
        (&core_and_exss, &named, Codec::DtsHdHr),
        (&dts_au(9, 1, false, None), &[], Codec::Dts),
        (&dts_au(9, 1, false, None), &named, Codec::Dts),
        (&vec![0xAB; 16], &named, Codec::DtsHdMa),
    ] {
        let blocks = [0, 1, 2].map(|ms| block_at(ms, au));
        let entries = [entry(1, 2, ebml::CODEC_DTS, name)];
        let mut s = open(mkv(&entries, &cluster(&blocks)));
        assert_eq!(audio(&s).codec, want);
        let frames = drain(&mut s);
        let times: Vec<i64> = frames.iter().map(|f| f.pts).collect();
        assert_eq!(times, [0, 1_000_000, 2_000_000], "{want:?}");
        assert!(frames.iter().all(|f| f.data == *au), "{want:?}");
    }
}

// One frame that lost its DTS-HD part says nothing against the name, nor does it in our own file.
#[test]
fn the_first_frames_together_show_the_dts_variant() {
    use packetizer::test_util::dts::dts_au;
    let (core, high) = (dts_au(9, 1, false, None), dts_au(9, 1, false, Some(8)));
    let lossless = [&high[..], &[0x41, 0xA2, 0x95, 0x47]].concat();
    let named = string(ebml::TRACK_NAME, "DTS-HD Master Audio 5.1");
    let read = |app: &str, name: &[u8], frames: &[&Vec<u8>]| {
        let blocks: Vec<_> = frames.iter().map(|f| block(f)).collect();
        let s = open(segment(&[
            el(ebml::INFO, &string(ebml::MUXING_APP, app)),
            el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_DTS, name)),
            cluster(&blocks),
        ]));
        audio(&s).codec
    };
    for name in [&named[..], &[]] {
        let codec = read("libmatroska", name, &[&core, &high, &lossless]);
        assert_eq!(codec, Codec::DtsHdMa);
        let codec = read("libmatroska", name, &[&core, &high, &core]);
        assert_eq!(codec, Codec::DtsHdHr);
    }
    assert_eq!(read("libmatroska", &named, &[&core; 20]), Codec::Dts);
    assert_eq!(read("freemkv 1.9.0", &named, &[&core; 20]), Codec::DtsHdMa);
}

// Only DTS Express is a secondary track by its name.
#[test]
fn a_wrong_dts_express_name_leaves_a_main_track() {
    let au = packetizer::test_util::dts::dts_au(9, 1, false, None);
    let named = string(ebml::TRACK_NAME, "DTS Express 2.0");
    let entries = [entry(1, 2, ebml::CODEC_DTS, &named)];
    let s = open(mkv(&entries, &cluster(&[block(&au)])));
    assert_eq!((audio(&s).codec, audio(&s).secondary), (Codec::Dts, false));
}

#[test]
fn a_vobsub_palette_reaches_the_subtitle_stream() {
    let idx = b"size: 720x480\npalette: 000000";
    for (codec_id, want) in [
        (ebml::CODEC_VOBSUB, Some(&idx[..])),
        (ebml::CODEC_PGS, None),
    ] {
        let extra = el(ebml::CODEC_PRIVATE, idx);
        let s = open(mkv(&[entry(1, 17, codec_id, &extra)], &[]));
        match &s.info().streams[0] {
            Stream::Subtitle(t) => assert_eq!(t.codec_data.as_deref(), want),
            other => panic!("expected a subtitle, got {other:?}"),
        }
    }
}

fn probe_info(info: &[Vec<u8>]) -> MkvProbe {
    let bytes = segment(&[
        el(ebml::INFO, &info.concat()),
        el(ebml::TRACKS, &entry(1, 1, ebml::CODEC_H264, &[])),
    ]);
    probe_mkv(&bytes[..]).unwrap()
}

fn duration(ticks: f64) -> Vec<u8> {
    el(ebml::DURATION, &ticks.to_be_bytes())
}

#[test]
fn a_zero_timestamp_scale_times_the_duration_like_the_frames() {
    let p = probe_info(&[uint(ebml::TIMESTAMP_SCALE, 0), duration(5000.0)]);
    assert_eq!(p.timestamp_scale, 1_000_000);
    assert_eq!(p.duration_secs, Some(5.0));
}

#[test]
fn a_non_finite_or_negative_duration_is_absent() {
    for bad in [f64::NAN, f64::INFINITY, -1.0] {
        assert_eq!(probe_info(&[duration(bad)]).duration_secs, None, "{bad}");
    }
}

#[test]
fn text_that_is_not_utf8_is_left_out_not_fatal() {
    let name = el(ebml::TRACK_NAME, b"Fran\xE7ais");
    let bytes = segment(&[
        el(ebml::INFO, &el(ebml::TITLE, b"Caf\xE9")),
        el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &name)),
        cluster(&[block(&[1])]),
    ]);
    assert_eq!(probe_mkv(&bytes[..]).expect("probes").title, None);
    let (mut s, events) = capture(|| open(bytes));
    assert_eq!(warned(&events, "is not UTF-8"), 1, "once for a file");
    assert_eq!(audio(&s).label, "");
    assert_eq!(drain(&mut s).len(), 1);
    assert_eq!(s.errors(), 0);
}

#[test]
fn control_characters_in_mkv_text_are_escaped() {
    let hostile = "\u{1b}]0;x\u{7}";
    let info = [
        string(ebml::TITLE, hostile),
        string(ebml::MUXING_APP, hostile),
    ];
    let tracks = [
        entry(1, 2, ebml::CODEC_AC3, &string(ebml::TRACK_NAME, hostile)),
        entry(2, 2, hostile, &[]),
        entry(3, 2, ebml::CODEC_AC3, &string(ebml::TRACK_NAME, "Français")),
    ];
    let display = el(ebml::CHAPTER_DISPLAY, &string(ebml::CHAP_STRING, hostile));
    let edition = el(ebml::EDITION_ENTRY, &el(ebml::CHAPTER_ATOM, &display));
    let bytes = segment(&[
        el(ebml::INFO, &info.concat()),
        el(ebml::TRACKS, &tracks.concat()),
        el(ebml::CHAPTERS, &edition),
    ]);

    let probe = probe_mkv(&bytes[..]).expect("probes");
    let s = open(bytes);
    let title = s.info();
    match &title.streams[2] {
        Stream::Audio(a) => assert_eq!(a.label, "Français"),
        other => panic!("expected audio, got {other:?}"),
    }
    for text in [
        &title.playlist[..],
        &title.chapters[0].name,
        &audio(&s).label,
        &probe.title.expect("title"),
        &probe.muxing_app.expect("app"),
        &probe.tracks[1].codec_id,
    ] {
        assert!(!text.is_empty());
        assert!(!text.chars().any(char::is_control), "{text:?}");
    }
}

#[test]
fn a_void_before_the_segment_is_skipped() {
    let void = el(ebml::VOID, &[0; 3]);
    let mut bytes = mkv(
        &[entry(1, 2, ebml::CODEC_AC3, &[])],
        &cluster(&[block(&[1])]),
    );
    let at = el(ebml::EBML, &[]).len();
    bytes.splice(at..at, void);
    probe_mkv(&bytes[..]).expect("probe");
    probe_mkv_with_cues(Cursor::new(&bytes)).expect("probe with cues");
    assert_eq!(drain(&mut open(bytes)).len(), 1);
}

#[test]
fn a_long_form_track_number_vint_is_decoded() {
    let long = raw_block(&[0x08, 0, 0, 0, 1, 0x00, 0x00, 0x80, 0xAB]);
    assert_eq!(payloads(&mut ac3(&cluster(&[long]))), [[0xAB]]);
}

#[test]
fn a_malformed_block_is_counted_not_silently_skipped() {
    let cut_header = raw_block(&[0x81, 0x00]);
    let track_0 = raw_block(&[0x80, 0, 0, 0x80, 1]);
    let mut s = ac3(&cluster(&[cut_header, track_0, block(&[2])]));
    assert_eq!(payloads(&mut s), [[2]]);
    assert_eq!(lost(&s), (2, 7));
}

#[test]
fn a_block_of_an_undeclared_track_is_counted() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(2, 18, "B_BUTTONS", &[]),
    ];
    let blocks = [1, 9, 2].map(|n| raw_block(&[0x80 | n, 0, 0, 0x80, 1]));
    let mut s = open(mkv(&entries, &cluster(&blocks)));
    assert_eq!(drain(&mut s).len(), 1);
    assert_eq!(lost(&s), (1, 5));
}

#[test]
fn an_earlier_loss_does_not_silence_the_3d_warning() {
    let malformed = raw_block(&[0x81, 0x00]);
    let mut s = ac3(&cluster(&[malformed, group_with_additions(1)]));
    let (_, events) = capture(|| drain(&mut s));
    assert_eq!(warned(&events, "base-view only"), 1);
    assert_eq!(warned(&events, "malformed"), 1);
}

#[test]
fn block_additions_of_a_track_no_output_carries_are_no_loss() {
    let entries = [
        entry(1, 2, ebml::CODEC_AC3, &[]),
        entry(2, 17, "S_TEXT/WEBVTT", &[]),
        entry(3, 18, "B_BUTTONS", &[]),
    ];
    let groups = [1, 2, 3].map(group_with_additions);
    let mut s = open(mkv(&entries, &cluster(&groups)));
    let (_, events) = capture(|| drain(&mut s));
    assert_eq!(lost(&s), (1, 4));
    assert_eq!(warned(&events, "unknown codec"), 1);
}

#[test]
fn a_lace_without_durations_is_warned_about_once() {
    let laces = [xiph_laced(&[1; 8], &[2; 8]), xiph_laced(&[3; 8], &[4; 8])];
    let (frames, events) = capture(|| drain(&mut ac3(&cluster(&laces))));
    assert_eq!(frames.len(), 4);
    assert_eq!(warned(&events, "laced Block"), 1, "{events:?}");
}

// An element of unknown ID may be a block with a damaged ID: skipping it is said.
#[test]
fn an_element_of_unknown_id_leaves_a_trace() {
    let unknown = el(0xA2, &[0; 4]).repeat(2);
    let expected = [
        el(ebml::VOID, &[0; 4]),
        el(ebml::CRC_32, &[0; 4]),
        el(ebml::PREV_SIZE, &[1]),
        el(ebml::POSITION, &[1]),
    ]
    .concat();
    for (between, want) in [(unknown, 1), (expected, 0)] {
        let mut s = ac3(&cluster(&[block(&[1]), between, block(&[1])]));
        let (frames, events) = capture(|| drain(&mut s));
        assert_eq!((frames.len(), s.errors()), (2, 0));
        assert_eq!(warned(&events, "unknown ID"), want);
    }
}

// A Xiph lace declaring 200 bytes for its first frame, with 4 in all.
const BAD_LACE: [u8; 10] = [0x81, 0, 0, 0x82, 0x01, 0xC8, 0xAA, 0xBB, 0xCC, 0xDD];

#[test]
fn a_file_whose_only_block_is_dropped_is_invalid() {
    let mut s = ac3(&cluster(&[raw_block(&BAD_LACE)]));
    assert_eq!(read_error(&mut s), Some(Error::Invalid));
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 1);
}

#[test]
fn a_damaged_block_group_costs_only_itself() {
    let inner = el(ebml::BLOCK, &[0x81, 0, 0, 0, 0x42]);
    let bodies = [
        [&inner[..], &el(ebml::BLOCK_DURATION, &[0; 9])].concat(),
        [&inner[..], &el(ebml::DISCARD_PADDING, &[0; 9])].concat(),
        // A child running past the group, one of unknown size, a zero ID byte.
        [&inner[..], &[0xEC, 0x85]].concat(),
        [&inner[..], &[0xEC, 0xFF]].concat(),
        [&inner[..], &[0x00]].concat(),
        // Only a child header cut off by the group's end.
        vec![0x9B],
        [
            el(ebml::BLOCK, &BAD_LACE),
            el(ebml::BLOCK_ADDITIONS, &[0; 4]),
        ]
        .concat(),
    ];
    for (i, body) in bodies.iter().enumerate() {
        let damaged = el(ebml::BLOCK_GROUP, body);
        let mut s = ac3(&cluster(&[block(&[0x11]), damaged, block(&[0x22])]));
        assert_eq!(payloads(&mut s), [[0x11], [0x22]], "group {i}");
        assert_eq!(lost(&s), (1, body.len() as u64), "group {i}");
    }
}

// A group whose size is short ends inside its Block: what follows there is payload.
#[test]
fn a_damaged_group_with_a_wrong_size_is_an_error() {
    let inner = [0x81, 0, 0, 0, 0x42, 0x42, 0x84, 0, 0, 0, 0];
    let mut short = group(&[el(ebml::BLOCK, &inner)]);
    assert_eq!(short[1], 0x8D);
    short[1] = 0x86;
    let mut s = ac3(&cluster(&[block(&[0x11]), short, block(&[0x22])]));
    assert_eq!(s.read().unwrap().expect("a frame").data, [0x11]);
    assert_eq!(read_error(&mut s), Some(Error::Invalid));
}

// A block that runs past its Cluster has a wrong size: its end is no place to go on from.
#[test]
fn a_bad_lace_past_its_cluster_is_an_error() {
    let good = block(&[0x22]);
    let next = sized_cluster(&[at_time(1000), good.clone()]);
    let swallowed = &next[..next.len() - good.len()];
    let mut lace = raw_block(&[&BAD_LACE[..], swallowed].concat());
    lace.truncate(lace.len() - swallowed.len());
    let first = sized_cluster(&[at_time(0), good, lace]);
    let mut s = ac3(&[first, next].concat());
    assert!(s.read().unwrap().is_some());
    assert_eq!(read_error(&mut s), Some(Error::Lacing));
}

// Info, one track, a Cluster and trailing metadata in a sized Segment. Also the offset of
// the end of the first SimpleBlock.
fn sized_segment(with_sized_cluster: bool) -> (Vec<u8>, usize) {
    let first = [at_time(0), block(&[1, 2, 3])].concat();
    let second = group(&[
        el(ebml::BLOCK, &[0x81, 0, 1, 0, 4, 5]),
        uint(ebml::BLOCK_DURATION, 32),
    ]);
    let rest = [el(ebml::VOID, &[0; 5]), second].concat();
    let body = [&first[..], &rest].concat();
    let cluster = if with_sized_cluster {
        el(ebml::CLUSTER, &body)
    } else {
        unsized_el(ebml::CLUSTER, &body)
    };
    let metadata = [el(ebml::CUES, &[0; 20]), el(ebml::TAGS, &[0; 20])].concat();
    let after_first = rest.len() + metadata.len();
    let segment = [
        el(ebml::INFO, &[]),
        el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[])),
        cluster,
        metadata,
    ]
    .concat();
    let whole = [el(ebml::EBML, &[]), el(ebml::SEGMENT, &segment)].concat();
    let first_end = whole.len() - after_first;
    (whole, first_end)
}

// A file cut anywhere after its first frame ends with the loss counted, once.
#[test]
fn a_cut_at_any_byte_is_counted_once() {
    for with_sized_cluster in [true, false] {
        let (whole, first_end) = sized_segment(with_sized_cluster);
        let mut s = open(whole.clone());
        assert_eq!(drain(&mut s).len(), 2);
        assert_eq!(s.errors(), 0);
        for cut in first_end..whole.len() {
            let mut s = open(whole[..cut].to_vec());
            assert!(!drain(&mut s).is_empty(), "cut {cut}");
            assert_eq!(s.errors(), 1, "cut {cut}");
            assert!(s.lost_bytes() >= (whole.len() - cut) as u64, "cut {cut}");
            assert!(s.read().unwrap().is_none(), "cut {cut}");
            assert_eq!(s.errors(), 1, "cut {cut}");
        }
        // Cut inside the first block: no frame, so the source is invalid, not short.
        let mut s = open(whole[..first_end - 1].to_vec());
        assert_eq!(read_error(&mut s), Some(Error::Invalid));
    }
}

// A cut before the first frame is a damaged file, never an empty title to skip.
#[test]
fn a_source_cut_before_its_first_frame_is_invalid() {
    let (whole, _) = sized_segment(true);
    let cluster_id = [0x1F, 0x43, 0xB6, 0x75];
    let at = whole.windows(4).position(|w| w == cluster_id).unwrap();
    for cut in [at, at + 2] {
        let mut s = open(whole[..cut].to_vec());
        assert_eq!(read_error(&mut s), Some(Error::Invalid), "cut {cut}");
        assert_eq!(s.errors(), 1, "cut {cut}");
        assert!(s.read().unwrap().is_none(), "cut {cut}");
    }
    let mut s = ac3(&[]);
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 0);
}

#[test]
fn a_source_cut_short_is_counted_not_a_clean_end() {
    let body = [
        el(ebml::INFO, &[]),
        el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[])),
        cluster(&[block(&[1])]),
    ]
    .concat();
    // A sized Segment declaring `extra` bytes more than the file holds.
    let sized = |extra: u64| {
        let segment = header(ebml::SEGMENT, body.len() as u64 + extra);
        [&el(ebml::EBML, &[])[..], &segment, &body].concat()
    };
    let whole = segment(std::slice::from_ref(&body));
    let cut_in_an_id = [&whole[..], &[0x1F, 0x43]].concat();
    for (bytes, want) in [
        (sized(100), (1, 100)),
        (sized(0), (0, 0)),
        (cut_in_an_id, (1, 1)),
        (whole, (0, 0)),
    ] {
        let mut s = open(bytes);
        assert_eq!(drain(&mut s).len(), 1);
        assert_eq!(lost(&s), want);
        assert!(s.read().unwrap().is_none());
        assert_eq!(lost(&s), want, "counted once");
    }
}

#[test]
fn a_block_cut_in_a_file_without_sizes_is_counted() {
    let mut cut = cluster(&[block(&[1]), block(&[1])]);
    cut.pop();
    let mut s = ac3(&cut);
    assert_eq!(drain(&mut s).len(), 1);
    assert_eq!(lost(&s), (1, 5));
}

// CRC-32, Position, PrevSize and Attachments are legal where a cut can fall.
#[test]
fn a_cut_inside_any_legal_child_is_counted() {
    for id in [0xBF, 0xA7, 0xAB, 0x1941_A469] {
        let mut s = ac3(&cluster(&[block(&[1]), header(id, 1 << 20)]));
        assert!(s.read().unwrap().is_some());
        assert!(s.read().expect("a cut, not bad data").is_none(), "{id:#x}");
        assert_eq!(s.errors(), 1, "{id:#x}");
    }
}

// With no sizes around it, an unknown ID may be payload read as a header.
#[test]
fn an_unknown_element_past_eof_in_a_file_without_sizes_is_an_error() {
    let mut s = ac3(&cluster(&[block(&[1]), header(0x4242, 1 << 20)]));
    assert!(s.read().unwrap().is_some());
    assert_eq!(read_error(&mut s), Some(Error::Invalid));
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
    assert_eq!(read_error(&mut s), Some(Error::Invalid));
}

// Audio ahead of the first picture does not make a file cut inside that picture usable.
#[test]
fn a_cut_inside_the_first_picture_is_an_error() {
    let sound = raw_block(&[0x82, 0, 0, 0x80, 1]);
    let mut cut = cluster(&[sound, block(&[1, 2, 3])]);
    cut.pop();
    let entries = [
        entry(1, 1, ebml::CODEC_H264, &[]),
        entry(2, 2, ebml::CODEC_AC3, &[]),
    ];
    let mut s = open(mkv(&entries, &cut));
    assert_eq!(s.read().unwrap().expect("audio").track, 1);
    assert_eq!(read_error(&mut s), Some(Error::Invalid));
}

// A cut met while `open` reads ahead for a DTS variant or a PCM depth: the frames ahead
// of it are good, so the read reports it after them.
#[test]
fn a_fault_met_while_probing_ends_the_read_not_the_open() {
    for probed in [ebml::CODEC_DTS, ebml::CODEC_PCM_LE] {
        let entries = [
            entry(1, 1, ebml::CODEC_H264, &[]),
            entry(2, 2, probed, &[]),
            entry(3, 2, ebml::CODEC_AC3, &[]),
        ];
        let sound = raw_block(&[0x83, 0, 0, 0x80, 0xAB]);
        let mut bytes = mkv(&entries, &cluster(&[sound, block(&[7; 64])]));
        bytes.truncate(bytes.len() - 32);
        let mut s = open(bytes);
        let first = s.read().unwrap().expect("the frame ahead of the cut");
        assert_eq!(first.data, [0xAB], "{probed}");
        assert_eq!(read_error(&mut s), Some(Error::Invalid), "{probed}");
    }
}

#[test]
fn bytes_after_a_sized_segment_are_not_read() {
    let void = el(ebml::VOID, &[0; 5]);
    let id3 = [&b"TAG"[..], &[b' '; 125]].concat();
    let void_then_zeros = [&void[..], &[0; 16]].concat();
    for with_sized_cluster in [true, false] {
        let (whole, _) = sized_segment(with_sized_cluster);
        for tail in [&[0; 16][..], &id3, &[0x1A], &void_then_zeros] {
            let mut s = open([&whole[..], tail].concat());
            assert_eq!(drain(&mut s).len(), 2, "{with_sized_cluster} {tail:?}");
            assert_eq!(s.errors(), 0, "{with_sized_cluster} {tail:?}");
            assert!(s.read().unwrap().is_none());
        }
    }

    // A Cluster past the end: the Segment's size was too small, and it is still the title, also
    // behind a Void or an element this reader does not know.
    let children = [at_time(0), block(&[9])];
    let second = sized_cluster(&children);
    for between in [vec![], el(0x4242, &[0; 4]), void] {
        let (whole, _) = sized_segment(true);
        let bytes = [&whole[..], &between, &second].concat();
        assert_eq!(drain(&mut open(bytes)).len(), 3);
    }

    // An earlier Cluster declaring more than the file holds is still a cut.
    let present = (children.concat().len() + second.len()) as u64;
    let segment = [
        el(ebml::INFO, &[]),
        el(ebml::TRACKS, &entry(1, 2, ebml::CODEC_AC3, &[])),
        header(ebml::CLUSTER, present + 100),
        children.concat(),
        second,
    ]
    .concat();
    let mut s = open([el(ebml::EBML, &[]), el(ebml::SEGMENT, &segment)].concat());
    assert_eq!(drain(&mut s).len(), 2);
    assert_eq!(lost(&s), (1, 100));
}

#[test]
fn a_second_file_after_the_segment_is_reported() {
    let (whole, _) = sized_segment(true);
    for (copies, want) in [(1, 0), (2, 1)] {
        let mut s = open(whole.repeat(copies));
        let (frames, events) = capture(|| drain(&mut s));
        assert_eq!((frames.len(), s.errors()), (2, 0), "{copies}");
        let said = warned(&events, "bytes after its Segment");
        assert_eq!(said, want, "{copies}");
    }
}

// RFC 9559 5.1.3.1: a Cluster's Timestamp SHOULD come first, so a block ahead of it is legal.
// The blocks of a Cluster that never states one are counted, not given the time before.
#[test]
fn blocks_wait_for_the_time_of_their_cluster() {
    let simple = |rel| block_at(rel, &[0xAB]);
    let grouped = |rel| group(&[el(ebml::BLOCK, &[0x81, 0x00, rel, 0x00, 0xAB])]);
    let first = || sized_cluster(&[at_time(1000), simple(0)]);
    let late = || sized_cluster(&[simple(5), at_time(2000), simple(10)]);
    // The ID of its Timestamp is damaged.
    let damaged = sized_cluster(&[el(0xE6, &[0x07, 0xD0]), simple(0), simple(10)]);
    let third = sized_cluster(&[at_time(3000), simple(0)]);
    for (clusters, pts_ms, losses) in [
        (vec![first(), damaged, third], &[1000, 3000][..], (2, 10)),
        (vec![first(), late()], &[1000, 2005, 2010], (0, 0)),
        // With no earlier time to mistake for its own, a block counts from 0.
        (vec![late()], &[5, 2010], (0, 0)),
        (
            vec![
                sized_cluster(&[at_time(1000), grouped(0)]),
                sized_cluster(&[grouped(5), at_time(2000), grouped(10)]),
            ],
            &[1000, 2005, 2010],
            (0, 0),
        ),
        (vec![first(), sized_cluster(&[simple(10)])], &[1000], (1, 5)),
    ] {
        let mut s = ac3(&clusters.concat());
        let got: Vec<i64> = drain(&mut s).iter().map(|f| f.pts / 1_000_000).collect();
        assert_eq!(got, pts_ms);
        assert_eq!(lost(&s), losses, "{pts_ms:?}");
        assert!(s.read().unwrap().is_none());
        assert_eq!(lost(&s), losses, "{pts_ms:?}");
    }
}
