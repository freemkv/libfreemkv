use super::block::{
    LACING_EBML, LACING_FIXED, block_vint, lace_svint, lace_vint, parse_block, parse_block_counted,
    split_lacing,
};
use super::content_encoding::Decode;
use super::ebml_read::{
    MAX_BLOCK_SIZE, MAX_CODEC_PRIVATE, MAX_CODEC_PRIVATE_TOTAL, MAX_STRING_LEN, MAX_UINT_LEN,
    checked_size, read_string_bounded, read_uint_bounded,
};
use super::header::{MAX_CHAPTERS, MAX_CHAPTERS_BYTES, parse_chapters, read_chapters_buf};
use super::pcm_infer::{DTS_PROBE_BYTES, PCM_PROBE_BYTES};
use super::track::{TrackTable, parse_track, ts_pid_for_track};
use super::write_setup::{
    MAX_WAITING_DEPS, MVC_PAIR_WINDOW, apply_coding_to_track, extract_mvc_params,
};
use super::*;
use packetizer::codec::coding::{CodingType, Mpeg2Coding, PictureInfo};
use packetizer::test_util::pes_frame;
use packetizer::{Frame, FrameSink as _, FrameSource as _, TrackTiming};
use std::io::Cursor;
use titles::test_util::{audio_stream, clip, subtitle_stream, video_stream};

const MS: i64 = 1_000_000;
const SEC: i64 = 1_000 * MS;

// ── Matroska files, element by element ───────────────────────

pub(super) fn el(id: u32, body: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_binary(&mut v, id, body).unwrap();
    v
}

pub(super) fn uint(id: u32, value: u64) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_uint(&mut v, id, value).unwrap();
    v
}

fn float(id: u32, value: f64) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_float(&mut v, id, value).unwrap();
    v
}

pub(super) fn string(id: u32, value: &str) -> Vec<u8> {
    el(id, value.as_bytes())
}

// An ID and a size, without the body the size promises.
fn head(id: u32, size: u64) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_id(&mut v, id).unwrap();
    ebml::write_size(&mut v, size).unwrap();
    v
}

pub(super) fn unsized_el(id: u32, body: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    ebml::write_id(&mut v, id).unwrap();
    ebml::write_unknown_size(&mut v).unwrap();
    v.extend_from_slice(body);
    v
}

fn segment(children: &[&[u8]]) -> Vec<u8> {
    let body = children.concat();
    [el(ebml::EBML, &[]), unsized_el(ebml::SEGMENT, &body)].concat()
}

// A TrackEntry; `extra` holds the children after the CodecID.
pub(super) fn entry(number: u64, kind: u64, codec_id: &str, extra: &[u8]) -> Vec<u8> {
    let body = [
        uint(ebml::TRACK_NUMBER, number),
        uint(ebml::TRACK_TYPE, kind),
        string(ebml::CODEC_ID, codec_id),
        extra.to_vec(),
    ];
    el(ebml::TRACK_ENTRY, &body.concat())
}

fn video_entry() -> Vec<u8> {
    entry(1, 1, ebml::CODEC_H264, &[])
}

// An AC-3 track, number 1.
fn audio_entry(extra: &[u8]) -> Vec<u8> {
    entry(1, 2, ebml::CODEC_AC3, extra)
}

// A file with an empty Info and these tracks; `rest` follows the Tracks element.
pub(super) fn mkv(entries: &[Vec<u8>], rest: &[u8]) -> Vec<u8> {
    let tracks = el(ebml::TRACKS, &entries.concat());
    segment(&[&el(ebml::INFO, &[]), &tracks, rest])
}

fn cluster(children: &[&[u8]]) -> Vec<u8> {
    unsized_el(ebml::CLUSTER, &children.concat())
}

// A keyframe SimpleBlock at its cluster's time.
fn block(track: u8, data: &[u8]) -> Vec<u8> {
    el(
        ebml::SIMPLE_BLOCK,
        &[&[0x80 | track, 0, 0, 0x80][..], data].concat(),
    )
}

// A Cluster at `ms` with one block.
fn block_at(track: u8, ms: u64, data: &[u8]) -> Vec<u8> {
    cluster(&[&uint(ebml::CLUSTER_TIMESTAMP, ms), &block(track, data)])
}

// A Cluster with one BlockGroup; `block` is the whole Block payload.
fn block_group(block: &[u8], extra: &[u8]) -> Vec<u8> {
    let body = [&el(ebml::BLOCK, block)[..], extra].concat();
    cluster(&[&el(ebml::BLOCK_GROUP, &body)])
}

// ── Reading and writing ──────────────────────────────────────

pub(super) fn open(bytes: Vec<u8>) -> MkvStream {
    MkvStream::open(Cursor::new(bytes)).unwrap()
}

pub(super) fn drain(stream: &mut MkvStream) -> Vec<Frame> {
    std::iter::from_fn(|| stream.read().expect("no read error")).collect()
}

fn read_all(bytes: Vec<u8>) -> Vec<Frame> {
    drain(&mut open(bytes))
}

fn is_invalid<T>(r: io::Result<T>) -> bool {
    r.err().and_then(|e| crate::error::held(&e)) == Some(crate::Error::Invalid)
}

fn stream_codec(s: &Stream) -> Codec {
    match s {
        Stream::Video(v) => v.codec,
        Stream::Audio(a) => a.codec,
        Stream::Subtitle(s) => s.codec,
    }
}

// The codec of each stream `s` offers.
fn codecs(s: &MkvStream) -> Vec<Codec> {
    s.info().streams.iter().map(stream_codec).collect()
}

fn payloads(frames: &[Frame]) -> Vec<&[u8]> {
    frames.iter().map(|f| &f.data[..]).collect()
}

fn pts_of(frames: &[Frame], track: usize) -> Vec<i64> {
    let on_track = frames.iter().filter(|f| f.track == track);
    on_track.map(|f| f.pts).collect()
}

// An output the test still owns after `MkvStream` took it.
#[derive(Clone, Default)]
struct SharedOut(std::sync::Arc<std::sync::Mutex<Cursor<Vec<u8>>>>);

impl SharedOut {
    fn bytes(&self) -> Vec<u8> {
        self.0.lock().unwrap().get_ref().clone()
    }
}

impl io::Write for SharedOut {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl io::Seek for SharedOut {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.0.lock().unwrap().seek(pos)
    }
}

fn writer(title: &DiscTitle) -> (SharedOut, MkvStream) {
    let out = SharedOut::default();
    let s = MkvStream::create(Box::new(out.clone()), title, &Default::default()).unwrap();
    (out, s)
}

fn mux(title: &DiscTitle, frames: &[Frame]) -> Vec<u8> {
    let (out, mut s) = writer(title);
    for f in frames {
        s.write(f).unwrap();
    }
    s.finish().unwrap();
    out.bytes()
}

// The tracks of a stream whose header is not written yet.
fn pending_tracks(s: &MkvStream) -> &[MkvTrack] {
    match &s.mode {
        Mode::Write(WriteMode::Pending(p)) => &p.tracks,
        _ => panic!("expected a pending write stream"),
    }
}

// The bytes before the first Cluster, so that no frame data passes for a header element.
fn tracks_region(data: &[u8]) -> &[u8] {
    let cluster = data.windows(4).position(|w| w == [0x1F, 0x43, 0xB6, 0x75]);
    &data[..cluster.unwrap_or(data.len())]
}

// The value of the first one-byte element `id` in the track headers.
fn header_byte(data: &[u8], id: u32) -> Option<u8> {
    let mut at = tracks_region(data).windows(3);
    at.find(|w| w[..2] == [id as u8, 0x81]).map(|w| w[2])
}

fn title_of(streams: Vec<Stream>) -> DiscTitle {
    DiscTitle {
        codec_privates: vec![None; streams.len()],
        streams,
        ..DiscTitle::empty()
    }
}

const AVCC: [u8; 6] = [0x01, 0x64, 0x00, 0x1F, 0xFF, 0xE1];

// An H.264 track with a minimal avcC, then `more` without codec data.
fn h264_title(more: impl IntoIterator<Item = Stream>) -> DiscTitle {
    let mut streams = vec![Stream::Video(video_stream(0x1011, Codec::H264))];
    streams.extend(more);
    let mut t = title_of(streams);
    t.playlist = "FinishTitle".into();
    t.codec_privates[0] = Some(AVCC.to_vec());
    t
}

fn ac3(pid: u16) -> Stream {
    Stream::Audio(audio_stream(pid, Codec::Ac3))
}

fn mpeg2_pic(kind: CodingType, top_field_first: bool, progressive: bool) -> PictureInfo {
    let coding = Mpeg2Coding {
        top_field_first,
        repeat_first_field: false,
        progressive_frame: progressive,
        progressive_sequence: false,
        frame_picture: true,
    };
    PictureInfo::mpeg2(kind, coding)
}

fn warnings(events: &[crate::testlog::CapturedEvent], text: &str) -> usize {
    let warned = events.iter().filter(|e| e.level == tracing::Level::WARN);
    warned.filter(|e| e.message().contains(text)).count()
}

// ── Blu-ray 3D: the two views ────────────────────────────────

// Length-prefixed NALs, as the H.264 parser emits them.
fn lp(nals: &[&[u8]]) -> Vec<u8> {
    let prefixed = |n: &&[u8]| [&(n.len() as u32).to_be_bytes()[..], *n].concat();
    nals.iter().flat_map(prefixed).collect()
}

// A dependent-view access unit: subset SPS (NAL 15), PPS (8) and slice extension (20).
const SUBSET_SPS: [u8; 5] = [0x6F, 0x80, 0x00, 0x33, 0xAA];
const DEP_PPS: [u8; 3] = [0x68, 0xEE, 0x3C];
const DEP_SLICE: [u8; 3] = [0x74, 0x11, 0x22];

#[test]
fn extract_mvc_params_takes_the_first_subset_sps_and_pps() {
    const OTHER_SPS: [u8; 5] = [0x6F, 0x99, 0x11, 0x22, 0x33];
    const OTHER_PPS: [u8; 3] = [0x68, 0x77, 0x66];
    for data in [
        lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]),
        lp(&[&[], &SUBSET_SPS, &DEP_PPS]),
        lp(&[&SUBSET_SPS, &OTHER_SPS, &DEP_PPS]),
        lp(&[&DEP_PPS, &OTHER_PPS, &SUBSET_SPS]),
    ] {
        let want = Some((SUBSET_SPS.to_vec(), DEP_PPS.to_vec()));
        assert_eq!(extract_mvc_params(&data), want, "{data:02X?}");
    }
    for data in [
        lp(&[&SUBSET_SPS, &DEP_SLICE]),
        lp(&[&DEP_PPS, &DEP_SLICE]),
        vec![],
        vec![0; 3],
        vec![0; 4],
        // A length past the end.
        vec![0, 0, 0, 10, 0x6F],
    ] {
        assert_eq!(extract_mvc_params(&data), None, "{data:02X?}");
    }
}

// Stream 0 is the base view, 1 a sound track and 2 the dependent view.
fn empty_merge() -> MvcMerge {
    MvcMerge {
        dep_stream_idx: 2,
        stream_to_track: vec![Some(0), Some(1), None],
        ..Default::default()
    }
}

fn base(pts: i64) -> Frame {
    pes_frame(0, pts, false, vec![0x61, 1])
}

fn dependent(pts: i64, data: Vec<u8>) -> Frame {
    pes_frame(2, pts, false, data)
}

// What the merge gave out: muxer track, PTS and dependent unit.
fn seen(out: Vec<(Frame, Option<Vec<u8>>)>) -> Vec<(usize, i64, Option<Vec<u8>>)> {
    let parts = |(f, dep): (Frame, Option<Vec<u8>>)| (f.track, f.pts, dep);
    out.into_iter().map(parts).collect()
}

#[test]
fn mvc_merge_pairs_base_and_dependent_by_pts() {
    let mut m = empty_merge();
    let dep = lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]);
    assert!(m.ingest(base(100)).is_empty(), "held for its dependent");
    let out = m.ingest(dependent(100, dep.clone()));
    assert_eq!(seen(out), [(0, 100, Some(dep))]);
    assert!(m.captured_params.is_some());
    assert_eq!(m.passthrough_track(1), Some(Some(1)), "sound goes past");

    // The dependent unit first.
    let dep = lp(&[&DEP_SLICE]);
    assert!(m.ingest(dependent(200, dep.clone())).is_empty());
    assert_eq!(seen(m.ingest(base(200))), [(0, 200, Some(dep))]);
}

#[test]
fn a_dependent_view_pairs_only_with_the_base_frame_of_the_same_pts() {
    let mut m = empty_merge();
    assert!(m.ingest(base(100)).is_empty());
    assert!(m.ingest(base(200)).is_empty());
    let out = m.ingest(dependent(200, vec![0x74]));
    assert!(out.is_empty(), "the frame at 100 still waits");
    assert_eq!(m.pending_base[0].additional, None);
    assert_eq!(m.pending_base[1].additional, Some(vec![0x74]));
}

#[test]
fn mvc_merge_releases_the_oldest_base_past_the_window_and_the_rest_at_eof() {
    let mut m = empty_merge();
    let frames = MVC_PAIR_WINDOW as i64 + 8;
    let mut out: Vec<_> = (0..frames).flat_map(|pts| m.ingest(base(pts))).collect();
    assert_eq!(out.len(), 8);
    assert_eq!(m.pending_base.len(), MVC_PAIR_WINDOW);
    out.extend(m.flush());
    let unpaired: Vec<_> = (0..frames).map(|pts| (0, pts, None)).collect();
    assert_eq!(seen(out), unpaired);
}

// The base parser drops a leading picture it cannot decode: its dependent unit has no base.
#[test]
fn mvc_merge_drops_the_dependent_of_a_dropped_base() {
    let mut m = empty_merge();
    assert!(m.ingest(dependent(1, vec![0x74, 1])).is_empty());
    assert!(m.ingest(dependent(3, vec![0x74, 3])).is_empty());
    assert_eq!(seen(m.ingest(base(3))), [(0, 3, Some(vec![0x74, 3]))]);
    assert!(m.flush().is_empty());
    assert_eq!(m.orphan_deps, 1);
}

// A disc stores runs of dependent units ahead of their base frames. Runs are sized in bytes, so
// small pictures make them long: 541 pictures at the start of one real title.
#[test]
fn mvc_merge_pairs_a_right_eye_view_that_runs_far_ahead() {
    let mut m = empty_merge();
    let unit = |pts: i64| pts.to_be_bytes().to_vec();
    for run in [0..541, 541..1_782] {
        for pts in run.clone() {
            assert!(m.ingest(dependent(pts, unit(pts))).is_empty());
        }
        for pts in run {
            assert_eq!(seen(m.ingest(base(pts))), [(0, pts, Some(unit(pts)))]);
        }
    }
    assert!(m.flush().is_empty());
    assert_eq!((m.orphan_deps, m.unpaired), (0, 0));
}

// At the byte limit the unit that waited longest goes, whatever its time: a clip can start
// earlier than the one before it.
#[test]
fn mvc_merge_gives_up_only_the_oldest_waiting_dependents() {
    for (size, times) in [
        (MAX_PENDING_BYTES / 3, &[900, 10, 20, 30][..]),
        (MAX_PENDING_BYTES / 2, &[900, 10, 20]),
        (MAX_PENDING_BYTES / 2 + 1, &[1, 2]),
    ] {
        let mut m = empty_merge();
        for &pts in times {
            assert!(m.ingest(dependent(pts, vec![0; size])).is_empty());
        }
        assert_eq!(m.orphan_deps, 1, "{size}");
        assert_eq!(m.waiting.len(), times.len() - 1, "{size}");
        for &pts in &times[1..] {
            assert!(m.ingest(base(pts))[0].1.is_some(), "{size}: {pts}");
        }
    }
}

#[test]
fn mvc_merge_bounds_the_count_of_waiting_dependents() {
    let mut m = empty_merge();
    for pts in 0..MAX_WAITING_DEPS as i64 {
        assert!(m.ingest(dependent(pts, vec![0])).is_empty());
    }
    assert_eq!((m.waiting.len(), m.orphan_deps), (MAX_WAITING_DEPS, 0));
    assert!(m.ingest(dependent(999_999, vec![0x74])).is_empty());
    assert_eq!((m.waiting.len(), m.orphan_deps), (MAX_WAITING_DEPS, 1));
    assert!(m.waiting.take(0).is_none() && m.waiting.take(1).is_some());
    assert_eq!(m.ingest(base(999_999))[0].1, Some(vec![0x74]));
}

#[test]
fn mvc_merge_bounds_the_bytes_of_waiting_base_frames() {
    let big = |pts, size| pes_frame(0, pts, false, vec![0; size]);
    let mut m = empty_merge();
    let half = MAX_PENDING_BYTES / 2 + 1;
    assert!(m.ingest(big(1, half)).is_empty());
    assert_eq!(seen(m.ingest(big(2, half))), [(0, 1, None)]);
    assert_eq!((m.unpaired, m.pending_base.len()), (1, 1));

    // One frame alone is kept, whatever its size.
    let mut m = empty_merge();
    assert!(m.ingest(big(1, MAX_PENDING_BYTES + 1)).is_empty());
    assert_eq!(m.pending_base.len(), 1);
    let out = m.ingest(dependent(1, vec![0x74]));
    assert_eq!(seen(out), [(0, 1, Some(vec![0x74]))]);
}

fn dependent_view() -> Stream {
    Stream::Video(VideoStream {
        secondary: true,
        label: MVC_DEPENDENT_LABEL.into(),
        ..video_stream(0x1012, Codec::H264)
    })
}

// Base view (0), dependent view (1) and sound (2).
fn mvc_title() -> DiscTitle {
    let base = Stream::Video(video_stream(0x1011, Codec::H264));
    title_of(vec![base, dependent_view(), ac3(0x1100)])
}

#[test]
fn a_base_and_dependent_video_pair_builds_the_mvc_merge_and_skips_the_dependent_track() {
    let (_, s) = writer(&mvc_title());
    let mvc = s.mvc.as_ref().unwrap();
    let indices = (mvc.base_stream_idx, mvc.dep_stream_idx, mvc.base_track_idx);
    assert_eq!(indices, (0, 1, 0));
    assert_eq!(mvc.stream_to_track, [Some(0), None, Some(1)]);
    assert_eq!(pending_tracks(&s).len(), 2);

    // A dependent view without a base is an ordinary track.
    let (_, s) = writer(&title_of(vec![dependent_view()]));
    assert!(s.mvc.is_none());
    assert_eq!(pending_tracks(&s).len(), 1);
}

// Two base frames and, `dep_offset` later than each, its dependent unit.
fn mvc_frames(dep: &[u8], dep_offset: i64) -> Vec<Frame> {
    let pair = |(i, pts): (u8, i64)| {
        let base = pes_frame(0, pts, i == 0, vec![0x65, 0x88, i]);
        [base, pes_frame(1, pts + dep_offset, i == 0, dep.to_vec())]
    };
    [(0, 0), (1, 41_708_333)]
        .into_iter()
        .flat_map(pair)
        .collect()
}

#[test]
fn a_3d_title_writes_the_mvc_mapping_the_block_additions_and_the_sound() {
    let dep = lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]);
    let mut frames = mvc_frames(&dep, 0);
    frames.insert(2, pes_frame(2, 10 * MS, true, vec![0xA5; 8]));
    frames.push(pes_frame(2, 42 * MS, true, vec![0xA6; 8]));
    let bytes = mux(&mvc_title(), &frames);

    let header = tracks_region(&bytes);
    let has = |needle: &[u8]| header.windows(needle.len()).any(|w| w == needle);
    assert!(has(&[0x41, 0xE4]), "BlockAdditionMapping");
    assert!(has(&SUBSET_SPS), "the mvcC record");

    let mut r = open(bytes);
    let back = drain(&mut r);
    assert_eq!(pts_of(&back, 0).len(), 2);
    assert_eq!(pts_of(&back, 1), [10 * MS, 42 * MS]);
    let sound = back.iter().find(|f| f.track == 1).unwrap();
    assert_eq!(sound.data, [0xA5; 8]);
    assert_eq!(r.errors(), 2, "one BlockAdditions per base frame");
    assert!(r.lost_bytes() >= 2 * dep.len() as u64);
}

// Sound ahead of the first IDR, both pairing orders, a lone dependent unit and an unpaired base
// at the end.
#[test]
fn write_owned_is_byte_identical_to_write_on_a_3d_title() {
    let dep = |i: u8| lp(&[&SUBSET_SPS, &DEP_PPS, &[0x74, 0x11, i]]);
    let mut frames = vec![
        pes_frame(2, 0, true, vec![0xA0; 64]),
        pes_frame(2, 32 * MS, true, vec![0xA1; 64]),
    ];
    for i in 0..13u8 {
        let pts = i as i64 * 41_708_333;
        let base = pes_frame(0, pts, i == 0, lp(&[&[0x65, 0x88, i], &[i; 300]]));
        let dep = pes_frame(1, pts, i == 0, dep(i));
        match i {
            12 => frames.push(base),
            _ if i % 2 == 0 => frames.extend([base, dep]),
            _ => frames.extend([dep, base]),
        }
        frames.push(pes_frame(2, 64 * MS + pts, true, vec![i; 64]));
    }
    frames.push(pes_frame(1, 999 * SEC, false, dep(99)));

    let borrowed = mux(&mvc_title(), &frames);
    let (out, mut s) = writer(&mvc_title());
    for f in frames {
        s.write_owned(f).unwrap();
    }
    s.finish().unwrap();
    assert!(out.bytes() == borrowed);

    let mut r = open(borrowed);
    assert_eq!(pts_of(&drain(&mut r), 0).len(), 13);
    assert!(r.errors() >= 12, "one BlockAdditions per paired base frame");
}

#[test]
fn a_3d_title_whose_dependent_view_is_dropped_says_so() {
    let run = |dep: &[u8], dep_offset: i64| {
        crate::testlog::capture(|| {
            let (_, mut s) = writer(&mvc_title());
            for f in mvc_frames(dep, dep_offset) {
                s.write(&f).unwrap();
            }
            s.finish().unwrap();
            s.undelivered_streams()
        })
    };
    let (undelivered, events) = run(&lp(&[&DEP_SLICE]), 0);
    assert_eq!(undelivered, [1]);
    assert!(warnings(&events, "base-view (2D) only") > 0);

    let full = lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]);
    let (undelivered, events) = run(&full, MS);
    assert_eq!(undelivered, [1]);
    assert!(warnings(&events, "did not pair") > 0);

    assert!(run(&full, 0).0.is_empty());
}

// Before the header the blob goes to the pending track, after it into the space an AAC track
// reserved.
#[test]
fn set_codec_private_translates_stream_indices_on_a_3d_title() {
    let mut title = mvc_title();
    title.streams[2] = Stream::Audio(audio_stream(0x1100, Codec::Aac));
    let (_, mut s) = writer(&title);
    assert!(!s.set_codec_private(1, &[9]).unwrap(), "no track");
    assert!(s.set_codec_private(0, &[1, 2]).unwrap());
    let private = |t: &MkvTrack| t.codec_private.clone();
    let privates: Vec<_> = pending_tracks(&s).iter().map(private).collect();
    assert_eq!(privates, [Some(vec![1, 2]), None]);

    let (out, mut s) = writer(&title);
    let dep = lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]);
    s.write(&pes_frame(0, 0, true, vec![0x65, 0x88])).unwrap();
    s.write(&pes_frame(1, 0, true, dep)).unwrap();
    assert!(matches!(s.mode, Mode::Write(WriteMode::Active(_))));
    assert!(s.set_codec_private(2, &[0x11, 0x90]).unwrap());
    s.finish().unwrap();
    assert_eq!(open(out.bytes()).codec_private(1), Some(vec![0x11, 0x90]));
}

// A dependent view in BlockAdditions is not read, so its record is not handed on either. One in
// the Blocks themselves is.
#[test]
fn a_3d_track_read_back_has_a_plain_avcc() {
    let avcc: &[u8] = &[
        1, 0x64, 0x00, 0x29, 0xFF, 0xE1, 0, 2, 0x67, 0x64, 1, 0, 1, 0x68,
    ];
    let mvc = &[avcc, &[0, 0, 0, 11], b"mvcC", &[1; 7]].concat()[..];
    let mvcc_type = uint(ebml::BLOCK_ADD_ID_TYPE, 0x6D76_6343);
    let mapping = el(ebml::BLOCK_ADDITION_MAPPING, &mvcc_type);
    for (private, mapping, want) in [
        (mvc, &mapping[..], avcc),
        (avcc, &mapping, avcc),
        (mvc, &[], mvc),
    ] {
        let extra = [&el(ebml::CODEC_PRIVATE, private)[..], mapping].concat();
        let s = open(mkv(&[entry(1, 1, ebml::CODEC_H264, &extra)], &[]));
        assert_eq!(s.codec_private(0).as_deref(), Some(want));
    }
}

// ── Track setup from the first picture ───────────────────────

#[test]
fn apply_coding_to_track_sets_measured_field_order_never_guesses() {
    use ebml::{FIELD_ORDER_BFF as BFF, FIELD_ORDER_TFF as TFF, FIELD_ORDER_UNDETERMINED as NONE};
    let pic = |tff, progressive| Some(mpeg2_pic(CodingType::I, tff, progressive));
    for (resolution, coding, picture_seen, want) in [
        (Resolution::R576i, pic(false, false), true, (BFF, true)),
        (Resolution::R576i, pic(true, false), true, (TFF, true)),
        (Resolution::R576i, None, true, (NONE, true)),
        (Resolution::R576i, None, false, (NONE, true)),
        // A measured progressive picture overrides the declared 576i.
        (Resolution::R576i, pic(true, true), true, (NONE, false)),
        (Resolution::R1080p, pic(false, false), true, (NONE, false)),
    ] {
        let mut t = MkvTrack::video(&VideoStream {
            resolution,
            ..video_stream(0xE0, Codec::Mpeg2)
        });
        let declared = resolution == Resolution::R576i;
        assert_eq!((t.field_order, t.interlaced), (NONE, declared));
        apply_coding_to_track(&mut t, coding, picture_seen);
        assert_eq!((t.field_order, t.interlaced), want, "{coding:?}");
    }
}

#[test]
fn apply_coding_to_track_takes_only_measured_hdr10() {
    let hdr10 = packetizer::codec::Hdr10Metadata {
        display_primaries_x: [8500, 6550, 35400],
        display_primaries_y: [39850, 2300, 14600],
        white_point_x: 15635,
        white_point_y: 16450,
        max_display_mastering_luminance: 10_000_000,
        min_display_mastering_luminance: 1,
        max_content_light_level: Some(1000),
        max_pic_average_light_level: Some(400),
    };
    let pic = PictureInfo::coding_type_only(CodingType::I);
    for (coding, want) in [
        (Some(pic.with_hdr10(Some(hdr10))), Some(hdr10)),
        (Some(pic), None),
        (None, None),
    ] {
        let mut t = MkvTrack::video(&VideoStream {
            hdr: HdrFormat::Hdr10,
            ..video_stream(0xE0, Codec::Hevc)
        });
        assert_eq!(t.hdr10, None);
        apply_coding_to_track(&mut t, coding, true);
        assert_eq!(t.hdr10, want);
    }
}

// ── Sizes and track numbers of an untrusted file ─────────────

#[test]
fn ts_pid_for_track_maps_and_leaves_overflow_unassigned() {
    for (number, pid) in [
        (1, 0x1011),
        (2, 0x1100),
        (3, 0x1101),
        // The last number inside the 13-bit PID space.
        (0xF01, 0x1FFF),
        (0xF02, 0),
        (u16::MAX, 0),
    ] {
        assert_eq!(ts_pid_for_track(number).unwrap(), pid, "{number}");
    }
    assert!(is_invalid(ts_pid_for_track(0)));
}

// 65537 cut to 16 bits is the valid number 1.
#[test]
fn a_track_number_past_u16_names_no_stream() {
    let mut widest = TrackTable::contiguous(1);
    widest.rows[0].num = u16::MAX;
    assert_eq!(widest.index_of(65_535), Some(0));
    for number in [0, 65_536, 65_537] {
        assert_eq!(TrackTable::contiguous(1).index_of(number), None);
    }
}

#[test]
fn the_untrusted_size_caps_admit_real_discs_and_reject_hostile_ones() {
    for (cap, fits, too_large) in [
        (256, &[100, 256][..], &[257][..]),
        (MAX_BLOCK_SIZE, &[2 << 20], &[65 << 20, 4 << 30]),
        (MAX_CODEC_PRIVATE, &[2 << 20], &[17 << 20]),
        (MAX_STRING_LEN, &[4096], &[65 << 10]),
        (MAX_UINT_LEN, &[8], &[9]),
    ] {
        for &size in fits {
            assert_eq!(checked_size(size, cap).unwrap() as u64, size);
        }
        for &size in too_large {
            assert!(is_invalid(checked_size(size, cap)), "{size} over {cap}");
        }
    }
}

// The bytes are all there, so only the cap rejects the size.
#[test]
fn bounded_reads_reject_a_value_over_its_cap() {
    let data = [0u8, 0, 0, 0, 0, 0, 1, 2, 0];
    assert_eq!(read_uint_bounded(&mut &data[..], 8).unwrap(), 0x0102);
    assert!(is_invalid(read_uint_bounded(&mut &data[..], 9)));
    let long = vec![b'a'; MAX_STRING_LEN as usize + 1];
    let size = long.len() as u64;
    assert!(is_invalid(read_string_bounded(&mut &long[..], size)));
}

// ── Headers ──────────────────────────────────────────────────

#[test]
fn a_malformed_header_is_an_invalid_source() {
    let info = el(ebml::INFO, &[]);
    let tracks = el(ebml::TRACKS, &video_entry());
    let with_info = |info: &[u8]| segment(&[info, &tracks]);
    let large_private = el(
        ebml::CODEC_PRIVATE,
        &vec![0; MAX_CODEC_PRIVATE as usize + 1],
    );
    let long_title = el(ebml::TITLE, &vec![b'a'; MAX_STRING_LEN as usize + 1]);
    // An Info that ends before the body its Title claims; the bytes are there.
    let overrun = [el(ebml::INFO, &head(ebml::TITLE, 1000)), vec![b'a'; 1000]].concat();
    let unsized_number = unsized_el(ebml::TRACK_NUMBER, &[]);
    let mut cut = segment(&[&el(ebml::INFO, &uint(ebml::TIMESTAMP_SCALE, 1_000_000))]);
    cut.pop();
    for (what, bytes) in [
        ("no Matroska", vec![0x47; 188]),
        ("Segment first", el(ebml::SEGMENT, &[])),
        ("no Segment", [el(ebml::EBML, &[]), info].concat()),
        ("track 0", mkv(&[entry(0, 1, "", &[])], &[])),
        ("track 65536", mkv(&[entry(65_536, 1, "", &[])], &[])),
        ("track 65537", mkv(&[entry(65_537, 1, "", &[])], &[])),
        ("CodecPrivate", mkv(&[audio_entry(&large_private)], &[])),
        ("long Title", with_info(&el(ebml::INFO, &long_title))),
        ("child past Info", with_info(&overrun)),
        (
            "unknown child size",
            mkv(&[el(ebml::TRACK_ENTRY, &unsized_number)], &[]),
        ),
        ("cut in a value", cut),
    ] {
        assert!(is_invalid(probe_mkv(&bytes[..])), "{what}");
        assert!(is_invalid(MkvStream::open(Cursor::new(bytes))), "{what}");
    }
}

#[test]
fn total_codec_private_across_tracks_is_bounded() {
    let private = el(ebml::CODEC_PRIVATE, &vec![0; MAX_CODEC_PRIVATE as usize]);
    let source = |tracks: u64| {
        let entries: Vec<_> = (1..=tracks)
            .map(|n| entry(n, 2, ebml::CODEC_AC3, &private))
            .collect();
        MkvStream::open(Cursor::new(mkv(&entries, &[])))
    };
    assert!(source(2).is_ok());
    assert!(is_invalid(source(3)));
}

// 0 and a value that is negative as an i64 fall back to 1 ms; the multiply to ns saturates.
#[test]
fn the_timestamp_scale_times_the_frames_and_the_duration() {
    let huge_secs = 5000.0 * i64::MAX as f64 / 1e9;
    for (scale, want, secs) in [
        (0, 105 * MS, 5.0),
        (1_000_000, 105 * MS, 5.0),
        (u64::MAX, 105 * MS, 5.0),
        (i64::MAX as u64, i64::MAX, huge_secs),
        (100_000, 105 * 100_000, 0.5),
    ] {
        let children = [
            uint(ebml::TIMESTAMP_SCALE, scale),
            float(ebml::DURATION, 5000.0),
        ];
        let info = el(ebml::INFO, &children.concat());
        let tracks = el(ebml::TRACKS, &video_entry());
        let time = uint(ebml::CLUSTER_TIMESTAMP, 100);
        let frame = el(ebml::SIMPLE_BLOCK, &[0x81, 0, 5, 0x80, 0xAA]);
        let bytes = segment(&[&info, &tracks, &cluster(&[&time, &frame])]);
        let mut s = open(bytes);
        assert_eq!(s.info().duration_secs, secs, "{scale}");
        assert_eq!(pts_of(&drain(&mut s), 0), [want], "{scale}");
    }
}

#[test]
fn every_matroska_codec_id_decodes_to_its_codec_on_read_back() {
    let cases = [
        (1, ebml::CODEC_HEVC, Codec::Hevc),
        (1, ebml::CODEC_H264, Codec::H264),
        (1, ebml::CODEC_VC1, Codec::Vc1),
        (1, ebml::CODEC_MPEG2, Codec::Mpeg2),
        (1, "V_MPEG1", Codec::Mpeg1),
        (1, "V_AV1", Codec::Av1),
        (2, ebml::CODEC_AC3, Codec::Ac3),
        (2, ebml::CODEC_EAC3, Codec::Ac3Plus),
        (2, ebml::CODEC_TRUEHD, Codec::TrueHd),
        (2, ebml::CODEC_DTS, Codec::Dts),
        // No BitDepth and no blocks to infer it from: not presented as LPCM.
        (2, ebml::CODEC_PCM_BE, Codec::Unknown(0)),
        (2, ebml::CODEC_AAC, Codec::Aac),
        (2, ebml::CODEC_MP2, Codec::Mp2),
        (2, ebml::CODEC_MP3, Codec::Mp3),
        (2, ebml::CODEC_FLAC, Codec::Flac),
        (2, ebml::CODEC_OPUS, Codec::Opus),
        (17, ebml::CODEC_PGS, Codec::Pgs),
        (17, ebml::CODEC_VOBSUB, Codec::DvdSub),
        (2, "A_VORBIS", Codec::Unknown(0)),
    ];
    let entries: Vec<_> = (1..)
        .zip(&cases)
        .map(|(n, (kind, id, _))| entry(n, *kind, id, &[]))
        .collect();
    let want: Vec<_> = cases.iter().map(|(_, _, codec)| *codec).collect();
    assert_eq!(codecs(&open(mkv(&entries, &[]))), want);
}

#[test]
fn track_types_map_to_stream_kinds_and_unsupported_ones_are_dropped() {
    let s = open(mkv(
        &[
            video_entry(),
            entry(2, 2, ebml::CODEC_AC3, &[]),
            entry(3, 17, ebml::CODEC_PGS, &[]),
            entry(4, 18, "B_BUTTONS", &[]),
        ],
        &[],
    ));
    let [Stream::Video(video), Stream::Audio(_), Stream::Subtitle(_)] = &s.info().streams[..]
    else {
        panic!("{:?}", s.info().streams);
    };
    assert_eq!(video.pid, 0x1011);
}

// V_MS/VFW/FOURCC is any VFW codec: DivX and XviD are not VC-1.
#[test]
fn vfw_track_is_vc1_only_when_the_fourcc_says_so() {
    for (fourcc, want) in [
        (b"WVC1", Codec::Vc1),
        (b"wvc1", Codec::Vc1),
        (b"DIVX", Codec::Unknown(0)),
        (b"XVID", Codec::Unknown(0)),
    ] {
        let private = el(ebml::CODEC_PRIVATE, &vfw_header(fourcc));
        let s = open(mkv(&[entry(1, 1, ebml::CODEC_VC1, &private)], &[]));
        assert_eq!(codecs(&s), [want], "{fourcc:?}");
    }
}

fn vfw_header(fourcc: &[u8; 4]) -> Vec<u8> {
    let mut header = vec![0; 40];
    header[16..20].copy_from_slice(fourcc);
    header
}

#[test]
fn a_sub_44100_sampling_frequency_is_unknown_not_48k() {
    for (rate, want) in [
        (16_000.0, SampleRate::Unknown),
        (32_000.0, SampleRate::Unknown),
        (44_100.0, SampleRate::S44_1),
        (48_000.0, SampleRate::S48),
        (96_000.0, SampleRate::S96),
    ] {
        let audio = el(ebml::AUDIO, &float(ebml::SAMPLING_FREQUENCY, rate));
        let codec = string(ebml::CODEC_ID, ebml::CODEC_AC3);
        let number = uint(ebml::TRACK_NUMBER, 1);
        let body = [number, uint(ebml::TRACK_TYPE, 2), codec, audio].concat();
        let mut inflate_left = MAX_CODEC_PRIVATE_TOTAL;
        let track = parse_track(
            &mut &body[..],
            body.len() as u64,
            &mut inflate_left,
            &mut false,
        )
        .unwrap();
        let Some(Stream::Audio(a)) = track.stream else {
            panic!("{rate}: no audio stream");
        };
        assert_eq!(a.sample_rate, want, "{rate}");
        // An Audio master without Channels says 1.
        assert_eq!(a.channels, AudioChannels::Mono);
    }
}

// Each name stands after the Video master, so the walk over that must end where it ends.
#[test]
fn a_dolby_vision_enhancement_layer_is_secondary_by_either_label() {
    let children = [
        uint(ebml::PIXEL_HEIGHT, 720),
        uint(ebml::FLAG_INTERLACED, 1),
    ];
    let video = el(ebml::VIDEO, &children.concat());
    for (name, secondary) in [
        ("Dolby Vision EL", true),
        ("DV EL", true),
        ("Main Feature", false),
    ] {
        let extra = [&video[..], &string(ebml::TRACK_NAME, name)].concat();
        let s = open(mkv(&[entry(1, 1, ebml::CODEC_HEVC, &extra)], &[]));
        let Stream::Video(v) = &s.info().streams[0] else {
            panic!("{name}: no video stream");
        };
        assert_eq!(v.resolution, Resolution::R720p, "{name}");
        assert_eq!((&v.label[..], v.secondary), (name, secondary));
    }
}

// Track 2 has a type this crate does not carry.
#[test]
fn track_numbers_route_to_their_streams_whatever_their_order() {
    for (numbers, want) in [
        (&[(1, 1), (2, 18), (3, 2)][..], &[(1, 0), (3, 1)][..]),
        (&[(7, 1), (4, 2)], &[(7, 0), (4, 1)]),
    ] {
        let entries: Vec<_> = numbers
            .iter()
            .map(|&(n, kind)| entry(n, kind, "", &el(ebml::CODEC_PRIVATE, &[n as u8, 0xCC])))
            .collect();
        let blocks: Vec<_> = numbers
            .iter()
            .flat_map(|&(n, _)| block(n as u8, &[n as u8]))
            .collect();
        let mut s = open(mkv(&entries, &cluster(&[&blocks])));
        assert_eq!(s.info().streams.len(), want.len());
        for &(number, stream) in want {
            assert_eq!(s.codec_private(stream), Some(vec![number, 0xCC]));
        }
        assert_eq!(s.codec_private(want.len()), None);
        let frames = drain(&mut s);
        let got: Vec<_> = frames.iter().map(|f| (f.data[0], f.track)).collect();
        assert_eq!(got, want);
    }
}

// ── Blocks ───────────────────────────────────────────────────

#[test]
fn block_vint_decodes_every_width() {
    for (bytes, want) in [
        (&[0x81][..], (1, 1)),
        (&[0xFF], (0x7F, 1)),
        (&[0x40, 0x80], (0x80, 2)),
        (&[0x7F, 0xFF], (0x3FFF, 2)),
        (&[0x20, 0, 1], (1, 3)),
        (&[0x3F, 0xFF, 0xFF], (0x1F_FFFF, 3)),
        (&[0x10, 0, 0, 1], (1, 4)),
        (&[0x1F, 0xFF, 0xFF, 0xFF], (0x0FFF_FFFF, 4)),
        (&[0x08, 0, 0, 0, 0], (0, 5)),
        (&[0x01, 0, 0, 0, 0, 0, 0, 7], (7, 8)),
        // Empty, cut short, and wider than 8 octets.
        (&[], (0, 0)),
        (&[0x40], (0, 1)),
        (&[0x00, 0x11], (0, 1)),
    ] {
        assert_eq!(block_vint(bytes), want, "{bytes:02X?}");
    }
}

// The frame of an unlaced block in a file with tracks 1 to `tracks`.
fn parse_one(block: &[u8], ticks: i64, scale: i64, tracks: usize) -> Option<Frame> {
    let tracks = TrackTable::contiguous(tracks);
    let mut frames = parse_block(block, ticks, scale, &tracks, Some(40)).unwrap();
    assert!(frames.len() <= 1);
    frames.pop()
}

// The shortest block holds a track number, a time of two bytes and the flags.
#[test]
fn a_block_without_a_whole_header_or_a_declared_track_gives_no_frame() {
    for (block, tracks) in [
        (&[0x81, 0, 0][..], 1),
        (&[], 1),
        (&[0x40, 0x01, 0, 0], 2),
        (&[0x82, 0, 0, 0x80, 0xAA], 1),
        (&[0x80, 0, 0, 0x80, 0xEE], 1),
    ] {
        assert!(parse_one(block, 0, MS, tracks).is_none(), "{block:02X?}");
    }
    for (block, track, data) in [
        (&[0x82, 0, 0, 0x80, 0xAA][..], 1, &[0xAA][..]),
        (&[0x81, 0, 0, 0x80], 0, &[]),
        (&[0x40, 0x01, 0, 0, 0x80], 0, &[]),
    ] {
        let f = parse_one(block, 0, MS, 2).unwrap();
        assert_eq!((f.track, &f.data[..]), (track, data), "{block:02X?}");
    }
}

#[test]
fn a_block_gives_its_time_keyframe_flag_and_duration() {
    for (rel, ticks, scale, want) in [
        (10, 100, MS, 110 * MS),
        (10, 100, 90_000, 110 * 90_000),
        (-1, 100, MS, 99 * MS),
        // A hostile cluster time: the multiply and the add saturate.
        (0, i64::MAX, MS, i64::MAX),
        (i16::MAX, i64::MAX, MS, i64::MAX),
    ] {
        let [hi, lo] = i16::to_be_bytes(rel);
        for (flags, keyframe) in [(0x80, true), (0, false)] {
            let f = parse_one(&[0x81, hi, lo, flags, 0xAA], ticks, scale, 1).unwrap();
            assert_eq!((f.pts, f.keyframe), (want, keyframe), "{rel} {ticks}");
            assert_eq!(f.duration_ns, Some(40));
        }
    }
}

// In a BlockGroup the 0x80 bit is reserved: only a ReferenceBlock says "no keyframe".
#[test]
fn a_block_group_frame_is_a_keyframe_unless_it_references_another() {
    let mut reference = Vec::new();
    ebml::write_int(&mut reference, ebml::REFERENCE_BLOCK, -40).unwrap();
    for (reference, keyframe) in [(&reference[..], false), (&[], true)] {
        let body = [
            &el(ebml::BLOCK, &[0x82, 0, 5, 0, 0x11, 0x22, 0x33])[..],
            &uint(ebml::BLOCK_DURATION, 40),
            reference,
        ];
        let group = el(ebml::BLOCK_GROUP, &body.concat());
        let cluster = cluster(&[&uint(ebml::CLUSTER_TIMESTAMP, 100), &group]);
        let entries = [video_entry(), entry(2, 2, ebml::CODEC_AC3, &[])];
        let frames = read_all(mkv(&entries, &cluster));
        assert_eq!(payloads(&frames), [[0x11, 0x22, 0x33]]);
        let f = &frames[0];
        assert_eq!((f.track, f.keyframe), (1, keyframe));
        assert_eq!((f.pts, f.duration_ns), (105 * MS, Some(40_000_000)));
    }
}

#[test]
fn a_damaged_cluster_is_an_invalid_source_not_the_end() {
    let over_cap = MAX_BLOCK_SIZE + 1;
    let block = head(ebml::BLOCK, over_cap);
    let group = head(ebml::BLOCK_GROUP, block.len() as u64 + over_cap);
    for (what, children, zeros) in [
        ("SimpleBlock", head(ebml::SIMPLE_BLOCK, over_cap), over_cap),
        ("Block", [group, block].concat(), over_cap),
        ("cut SimpleBlock", head(ebml::SIMPLE_BLOCK, 64), 0),
        ("unsized group", unsized_el(ebml::BLOCK_GROUP, &[]), 0),
        // As an i64 it is negative.
        ("time", uint(ebml::CLUSTER_TIMESTAMP, u64::MAX), 0),
    ] {
        let start = Cursor::new(mkv(&[video_entry()], &cluster(&[&children])));
        let source = start.chain(io::repeat(0).take(zeros));
        let mut s = MkvStream::open(source).unwrap();
        assert!(is_invalid(s.read()), "{what}");
    }
    let last_time = block_at(1, i64::MAX as u64, &[0xAB]);
    let frames = read_all(mkv(&[video_entry()], &last_time));
    assert_eq!(pts_of(&frames, 0), [i64::MAX]);
}

#[test]
fn a_block_group_without_a_block_is_counted() {
    let group = el(ebml::BLOCK_GROUP, &uint(ebml::BLOCK_DURATION, 40));
    let mut s = open(mkv(&[video_entry()], &cluster(&[&group])));
    assert!(s.read().unwrap().is_none());
    assert_eq!(s.errors(), 1);
    assert!(s.lost_bytes() > 0);
}

#[test]
fn a_skipped_element_must_be_whole() {
    let first = block(1, &[0xAA]);
    let whole = cluster(&[&el(ebml::VOID, &[0; 8]), &first]);
    assert_eq!(read_all(mkv(&[video_entry()], &whole)).len(), 1);

    // A Void that claims 1 MiB and takes the rest of the title with it.
    let bad = [first, head(ebml::VOID, 1 << 20), block(1, &[0xBB])].concat();
    let mut s = open(mkv(&[video_entry()], &el(ebml::CLUSTER, &bad)));
    assert!(s.read().unwrap().is_some());
    assert!(is_invalid(s.read()), "it overruns a sized Cluster");

    // With no sized Segment or Cluster the file is only cut.
    let mut s = open(mkv(&[video_entry()], &cluster(&[&bad])));
    assert!(s.read().unwrap().is_some());
    assert!(s.read().unwrap().is_none());
    assert_eq!((s.errors(), s.lost_bytes()), (1, 1 << 20));
}

// ── Lacing (RFC 9559 10.3) ───────────────────────────────────

// 800 then 500 is the example of the RFC: a delta of -300.
#[test]
fn lace_vints_match_the_rfc_example() {
    assert_eq!(lace_vint(&[0x43, 0x20]), Some((800, 2)));
    assert_eq!(lace_svint(&[0x5E, 0xD3]), Some((-300, 2)));
    assert_eq!(lace_vint(&[0x81]), Some((1, 1)));
    assert_eq!(lace_svint(&[0x80]), Some((-63, 1)));
    assert_eq!(lace_vint(&[0x00, 0x01]), None, "wider than 8 octets");
    assert_eq!(lace_vint(&[0x43]), None, "cut short");
}

// Each body starts with the count of frames less one; a signed size is 0x80 | (delta + 63).
#[test]
fn a_laced_block_splits_into_its_frames() {
    const XIPH: u8 = 0x82;
    const FIXED: u8 = 0x84;
    const EBML: u8 = 0x86;
    for (flags, sizes, lens) in [
        (EBML, &[2, 0x83, 0xC0][..], &[3, 4, 5][..]),
        // Two frames store one size.
        (EBML, &[1, 0x83], &[3, 5]),
        (EBML, &[4, 0x83, 0xC1, 0xBC, 0xC1], &[3, 5, 2, 4, 6]),
        // A multiple of 255 ends in a 0.
        (XIPH, &[1, 0xFF, 0x00], &[255, 2]),
        (FIXED, &[2], &[2, 2, 2]),
    ] {
        let want: Vec<_> = (1u8..).zip(lens).map(|(i, &n)| vec![i; n]).collect();
        let lace = [&[0x81, 0, 0, flags][..], sizes, &want.concat()].concat();
        let period = uint(ebml::DEFAULT_DURATION, 24_000_000);
        let time = uint(ebml::CLUSTER_TIMESTAMP, 100);
        let cluster = cluster(&[&time, &el(ebml::SIMPLE_BLOCK, &lace)]);
        let frames = read_all(mkv(&[audio_entry(&period)], &cluster));
        assert_eq!(payloads(&frames), want);
        for (i, f) in (0..).zip(&frames) {
            assert_eq!((f.track, f.keyframe), (0, true));
            assert_eq!(f.pts, (100 + 24 * i) * MS);
            assert_eq!(f.duration_ns, Some(24_000_000));
        }
    }
}

#[test]
fn lace_sizes_that_do_not_fit_are_refused() {
    for (lacing, body) in [
        // No body: not three, nor one, empty frames.
        (LACING_FIXED, &[2][..]),
        (LACING_FIXED, &[0]),
        // 3 and then 4 less.
        (LACING_EBML, &[2, 0x83, 0xBB, 0, 0, 0]),
        // The second size is missing.
        (LACING_EBML, &[2, 0x83]),
    ] {
        assert_eq!(split_lacing(lacing, body), None, "{body:02X?}");
    }
}

#[test]
fn a_malformed_lace_is_dropped_and_counted() {
    for bad in [
        // Xiph: a first frame of 200 bytes, but 4 follow.
        &[0x81, 0, 0, 0x82, 1, 200, 0xAA, 0xBB, 0xCC, 0xDD][..],
        // Fixed: 4 bytes for 3 frames.
        &[0x81, 0, 0, 0x84, 2, 0xAA, 0xBB, 0xCC, 0xDD],
    ] {
        let cluster = cluster(&[&el(ebml::SIMPLE_BLOCK, bad), &block(1, &[0xEE])]);
        let mut s = open(mkv(&[audio_entry(&[])], &cluster));
        assert_eq!(payloads(&drain(&mut s)), [[0xEE]]);
        assert_eq!((s.errors(), s.lost_bytes()), (1, bad.len() as u64));
    }
}

// Two one-byte frames in a fixed lace.
const PAIR: [u8; 7] = [0x81, 0, 0, 0x04, 1, 0x11, 0x22];

// The BlockDuration is that of the whole lace.
#[test]
fn laced_block_duration_is_divided_across_the_lace() {
    let cluster = block_group(&PAIR, &uint(ebml::BLOCK_DURATION, 48));
    let frames = read_all(mkv(&[audio_entry(&[])], &cluster));
    assert_eq!(payloads(&frames), [[0x11], [0x22]]);
    assert_eq!(pts_of(&frames, 0), [0, 24 * MS]);
    assert_eq!(frames[0].duration_ns, Some(24_000_000));
}

#[test]
fn a_zero_or_absurd_default_duration_is_treated_as_absent() {
    for (ns, want) in [
        (0, None),
        (40_000_000, Some(40_000_000)),
        (2_000_000_000, Some(2_000_000_000)),
        (61_000_000_000, None),
    ] {
        let entry = audio_entry(&uint(ebml::DEFAULT_DURATION, ns));
        let frames = read_all(mkv(&[entry], &block_group(&PAIR, &[])));
        assert_eq!(pts_of(&frames, 0), [0, want.unwrap_or(0) as i64]);
        assert_eq!(frames[1].duration_ns, want, "{ns}");
    }
}

// Padding before the sound belongs to the first frame of a lace, padding after it to the last.
#[test]
fn discard_padding_lands_on_the_edge_frame_of_its_lace() {
    for (body, want) in [
        (&(-1_000_000i32).to_be_bytes()[..], [-1_000_000, 0]),
        (&1_000_000i32.to_be_bytes(), [0, 1_000_000]),
        // An empty element is the value 0.
        (&[], [0, 0]),
    ] {
        let padding = el(ebml::DISCARD_PADDING, body);
        let frames = read_all(mkv(&[audio_entry(&[])], &block_group(&PAIR, &padding)));
        let got: Vec<_> = frames.iter().map(|f| f.discard_padding_ns).collect();
        assert_eq!(got, want);
    }
}

// Stripped headers are put back on every laced frame; empty frames must not multiply the file.
#[test]
fn stripped_headers_cannot_multiply_a_file() {
    let parse = |prefix: usize, block: Vec<u8>, refused_left: &mut usize| {
        let mut tracks = TrackTable::contiguous(1);
        tracks.rows[0].decode = vec![Decode::Prefix(vec![0; prefix])];
        let (kept, lost) =
            parse_block_counted(block, 0, MS, &tracks, None, refused_left, &mut false).unwrap();
        (kept.len(), lost.len())
    };
    // Xiph lacing: 256 empty frames.
    let empty = [&[0x81, 0, 0, 0x82, 255][..], &[0; 255]].concat();
    let mut refused_left = 1 << 20;
    assert_eq!(parse(65_536, empty, &mut refused_left), (16, 240));
    assert_eq!(refused_left, 0);
    let plain = [&[0x81, 0, 0, 0x80][..], &[0; 200]].concat();
    assert_eq!(parse(4, plain, &mut refused_left), (1, 0));
}

// All four lacing modes, the reserved pattern included.
#[test]
fn lacing_split_never_panics() {
    crate::sweep::sweep("mkv_lacing", &[0x00], |b| {
        for lacing in 0..=3 {
            let _ = split_lacing(lacing, b);
        }
    });
}

// ── A failing disk ───────────────────────────────────────────

struct Fault;

impl Read for Fault {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::other("device failure"))
    }
}

#[test]
fn a_read_fault_propagates_instead_of_ending_the_stream() {
    let open = |bytes: Vec<u8>| MkvStream::open(Cursor::new(bytes).chain(Fault));
    let mut s = open(mkv(&[video_entry()], &block_at(1, 0, &[0xAB]))).unwrap();
    assert!(s.read().unwrap().is_some());
    assert_eq!(s.read().unwrap_err().kind(), io::ErrorKind::Other);

    let header = segment(&[&el(ebml::INFO, &[])]);
    let fault = open(header.clone()).err().unwrap();
    assert_eq!(fault.kind(), io::ErrorKind::Other);
    // A clean end at the same place only ends the header.
    let s = MkvStream::open(Cursor::new(header)).unwrap();
    assert!(s.info().streams.is_empty());
}

// VC-1 VfW frames wait for the next anchor: a fault must not take them along.
#[test]
fn frames_read_ahead_of_a_fault_come_out_first() {
    let private = el(ebml::CODEC_PRIVATE, &vfw_header(b"WVC1"));
    let entries = [
        entry(1, 1, ebml::CODEC_VC1, &private),
        entry(2, 2, ebml::CODEC_AC3, &[]),
    ];
    let i_picture = [0, 0, 1, 0x0F, 0xC0, 0, 0, 0, 0, 0, 0, 0, 1, 0x0D, 0xC0];
    let blocks = [
        block_at(1, 0, &i_picture),
        block_at(2, 0, &[0xA1]),
        block_at(1, 40, &[0, 0, 1, 0x0D, 0x00]),
        block_at(2, 40, &[0xA2]),
    ];
    let source = Cursor::new(mkv(&entries, &blocks.concat())).chain(Fault);
    let mut s = MkvStream::open(source).unwrap();
    let mut tracks = Vec::new();
    let fault = loop {
        match s.read() {
            Ok(f) => tracks.push(f.expect("the fault must not end the stream").track),
            Err(e) => break e,
        }
    };
    assert_eq!(tracks, [0, 1, 0, 1]);
    assert_eq!(fault.kind(), io::ErrorKind::Other);
}

// A Stop ends the open or the read at once: what was read ahead is not wanted any more.
#[test]
fn a_stop_waits_for_nothing() {
    let is_stop = |e: &io::Error| e.kind() == io::ErrorKind::Other;
    let open = |entries: &[Vec<u8>], blocks: &[Vec<u8>]| {
        let source = Cursor::new(mkv(entries, &blocks.concat())).chain(Fault);
        MkvStream::open_with_stop(source, is_stop)
    };
    // `open` reads ahead to the first DTS frame.
    let dts = [video_entry(), entry(2, 2, ebml::CODEC_DTS, &[])];
    let stopped = open(&dts, &[block_at(1, 0, &[1])]).err().unwrap();
    assert!(is_stop(&stopped));

    // A VC-1 frame waits for the next anchor.
    let private = el(ebml::CODEC_PRIVATE, &vfw_header(b"WVC1"));
    let vc1 = [entry(1, 1, ebml::CODEC_VC1, &private)];
    let i_picture = [0, 0, 1, 0x0F, 0xC0, 0, 0, 0, 0, 0, 0, 0, 1, 0x0D, 0xC0];
    let mut s = open(&vc1, &[block_at(1, 0, &i_picture)]).unwrap();
    assert!(is_stop(&s.read().unwrap_err()));
}

// An output that fails while the flag is set.
#[derive(Clone, Default)]
struct Flaky(SharedOut, std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Flaky {
    fn fail(&self, on: bool) {
        self.1.store(on, std::sync::atomic::Ordering::SeqCst);
    }
}

impl io::Write for Flaky {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.1.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.0.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl io::Seek for Flaky {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.0.seek(pos)
    }
}

// The header, a frame and a CodecPrivate written late: after any of them failed the file is torn.
#[test]
fn a_failed_write_fails_every_later_write_and_finish() {
    type Step = fn(&mut MkvStream) -> io::Result<()>;
    let key_frame = |pts, size| pes_frame(0, pts, true, vec![0; size]);
    let header: Step = |s| s.write(&pes_frame(0, 0, true, vec![1, 2, 3]));
    let frame: Step = |s| s.write(&pes_frame(0, 40 * MS, true, vec![0; 4 << 20]));
    let private: Step = |s| s.set_codec_private(1, &[0x11, 0x90]).map(|_| ());
    for (what, step, header_written) in [
        ("header", header, false),
        ("frame", frame, true),
        ("CodecPrivate", private, true),
    ] {
        let title = h264_title([Stream::Audio(audio_stream(0x1100, Codec::Aac))]);
        let out = Flaky::default();
        let mut s = MkvStream::create(Box::new(out.clone()), &title, &Default::default()).unwrap();
        if header_written {
            s.write(&key_frame(0, 16)).unwrap();
        }
        out.fail(true);
        assert!(step(&mut s).is_err(), "{what}");
        out.fail(false);
        let e = s.write(&key_frame(80 * MS, 16)).unwrap_err();
        let held = e.get_ref().and_then(|e| e.downcast_ref());
        assert_eq!(held, Some(&packetizer::Error::Closed), "{what}");
        assert!(s.finish().is_err(), "{what}");
    }
}

// The 3D merge holds the base frame: that it was not written must be said all the same.
#[test]
fn a_3d_title_takes_no_frame_after_a_failed_write() {
    let out = Flaky::default();
    let mut s =
        MkvStream::create(Box::new(out.clone()), &mvc_title(), &Default::default()).unwrap();
    let dep = lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]);
    let frames = mvc_frames(&dep, 0);
    s.write(&frames[0]).unwrap();
    out.fail(true);
    s.write(&frames[1]).unwrap_err();
    out.fail(false);
    let e = s.write(&frames[2]).unwrap_err();
    let held = e.get_ref().and_then(|e| e.downcast_ref());
    assert_eq!(held, Some(&packetizer::Error::Closed));
}

#[test]
fn a_frame_of_no_stream_is_refused() {
    let dep = lp(&[&SUBSET_SPS, &DEP_PPS, &DEP_SLICE]);
    for title in [h264_title([ac3(0x1100)]), mvc_title()] {
        let (_, mut s) = writer(&title);
        s.write(&pes_frame(0, 0, true, vec![0x65, 0x88])).unwrap();
        if s.mvc.is_some() {
            s.write(&pes_frame(1, 0, true, dep.clone())).unwrap();
        }
        let e = s.write(&pes_frame(9, 0, true, vec![1])).unwrap_err();
        let held = crate::error::held(&e);
        assert!(
            matches!(held, Some(crate::Error::TrackRange { track: 9, .. })),
            "{held:?}"
        );
    }
}

// ── What a file holds after `finish` ─────────────────────────

#[test]
fn finish_produces_a_readable_mkv_with_every_written_frame() {
    let frames = [
        pes_frame(0, 0, true, vec![0xA1; 48]),
        pes_frame(0, 41_708_333, false, vec![0xB2; 24]),
        pes_frame(0, 83_416_666, false, vec![0xC3; 96]),
    ];
    let mut s = open(mux(&h264_title([]), &frames));
    assert!(s.headers_ready());
    assert_eq!(s.info().playlist, "FinishTitle");
    assert_eq!(s.codec_private(0).as_deref(), Some(&AVCC[..]));
    // Times compared in whole milliseconds.
    let parts = |f: &Frame| (f.pts / MS, f.keyframe, f.data.clone());
    let back: Vec<_> = drain(&mut s).iter().map(parts).collect();
    assert_eq!(back, frames.each_ref().map(parts));
}

#[test]
fn finish_refuses_a_zero_frame_title_instead_of_reporting_success() {
    let (_, mut s) = writer(&h264_title([]));
    let e = s.finish().unwrap_err();
    assert_eq!(crate::error::held(&e), Some(crate::Error::Empty));
}

// With no video picture among the first frames the muxer is built anyway. The sound ahead of it
// precedes any keyframe cluster and may be dropped; what follows is kept.
#[test]
fn the_pending_frame_cap_builds_the_muxer_and_keeps_later_frames() {
    let (out, mut s) = writer(&h264_title([ac3(0x1100)]));
    let frames = MAX_PENDING_FRAMES as i64 + 1;
    let ((), events) = crate::testlog::capture(|| {
        for i in 0..frames {
            s.write(&pes_frame(1, i * MS, true, vec![0xA0; 8])).unwrap();
        }
    });
    assert!(matches!(s.mode, Mode::Write(WriteMode::Active(_))));
    assert_eq!(warnings(&events, "no video frame among the first"), 1);
    for i in 0..10 {
        let pts = (frames + i) * MS;
        s.write(&pes_frame(0, pts, i == 0, vec![0xB0; 8])).unwrap();
        s.write(&pes_frame(1, pts, true, vec![0xA1; 8])).unwrap();
    }
    s.finish().unwrap();
    let back = read_all(out.bytes());
    let count = |track, byte| {
        let same = |f: &&Frame| (f.track, f.data[0]) == (track, byte);
        back.iter().filter(same).count()
    };
    assert_eq!((count(0, 0xB0), count(1, 0xA1)), (10, 10));
    assert_eq!(back.len(), 20 + count(1, 0xA0), "frames on the wrong track");
}

#[test]
fn the_wait_for_the_first_picture_is_bounded_in_bytes() {
    const SIZE: usize = 4 << 20;
    let (_, mut s) = writer(&h264_title([ac3(0x1100)]));
    let ((), events) = crate::testlog::capture(|| {
        for i in 0..=(MAX_PENDING_BYTES / SIZE) as i64 {
            assert!(matches!(s.mode, Mode::Write(WriteMode::Pending(_))));
            s.write(&pes_frame(1, i * MS, true, vec![0xA0; SIZE]))
                .unwrap();
        }
    });
    assert!(matches!(s.mode, Mode::Write(WriteMode::Active(_))));
    assert_eq!(warnings(&events, "no video frame among the first"), 1);
}

#[test]
fn seconds_of_sound_before_the_first_picture_are_kept() {
    let sound = |i: i64| pes_frame(1, i * MS, true, vec![0xA0; 8]);
    let mut frames: Vec<_> = (0..5000).map(sound).collect();
    frames.push(pes_frame(0, 5 * SEC, true, vec![0xB0; 8]));
    let back = read_all(mux(&h264_title([ac3(0x1100)]), &frames));
    assert_eq!(pts_of(&back, 1).len(), 5000);
}

// The extension track of an MPEG-2 multichannel DVD has no Matroska mapping: it is left out,
// reported once its packets arrive, and the tracks after it move up.
#[test]
fn mp2_extension_track_is_left_out_and_later_tracks_still_mux() {
    let mp2 = |pid, label: &'static str| {
        Stream::Audio(AudioStream {
            label: label.into(),
            ..audio_stream(pid, Codec::Mp2)
        })
    };
    let title = h264_title([mp2(0xD0, MP2_EXTENSION_LABEL), mp2(0xC0, "")]);
    let (out, mut s) = writer(&title);
    assert!(s.undelivered_streams().is_empty(), "only declared so far");
    s.set_track_timing(1, Default::default()).unwrap();
    assert!(!s.set_codec_private(1, &[7]).unwrap());
    assert!(s.set_codec_private(2, &[8]).unwrap());
    assert_eq!(pending_tracks(&s).len(), 2);
    assert_eq!(pending_tracks(&s)[1].codec_private, Some(vec![8]));

    for (track, data) in [
        (0, vec![0xA1; 48]),
        (1, vec![0x7F, 0xF0, 0x01]),
        (2, vec![0xB2; 16]),
    ] {
        s.write(&pes_frame(track, 0, true, data)).unwrap();
    }
    assert_eq!(s.undelivered_streams(), [1]);
    s.finish().unwrap();
    let mut back = open(out.bytes());
    assert_eq!(back.info().streams.len(), 2);
    let frames = drain(&mut back);
    let got: Vec<_> = frames.iter().map(|f| (f.track, &f.data[..])).collect();
    assert_eq!(got, [(0, &[0xA1; 48][..]), (1, &[0xB2; 16])]);
}

// A buffered frame for a track the muxer does not have is dropped, the ones around it are not.
#[test]
fn an_out_of_range_buffered_frame_does_not_fail_activation() {
    let frames = [(1, 0), (5, 0), (1, 32), (0, 0), (0, 40)]
        .map(|(track, ms)| pes_frame(track, ms * MS, ms == 0, vec![0x65; 4]));
    let back = read_all(mux(&three_track_title(true), &frames));
    assert_eq!((pts_of(&back, 0).len(), pts_of(&back, 1).len()), (2, 2));
}

fn three_track_title(forced: bool) -> DiscTitle {
    title_of(vec![
        Stream::Video(VideoStream {
            resolution: Resolution::R720p,
            label: "Feature".into(),
            ..video_stream(0x1011, Codec::H264)
        }),
        Stream::Audio(AudioStream {
            channels: AudioChannels::Surround51,
            label: "English (Dolby Digital 5.1)".into(),
            ..audio_stream(0x1100, Codec::Ac3)
        }),
        Stream::Subtitle(SubtitleStream {
            language: "fra".into(),
            forced,
            ..subtitle_stream(0x1200, Codec::DvdSub)
        }),
    ])
}

#[test]
fn track_entry_metadata_survives_a_write_read_round_trip() {
    for forced in [true, false] {
        let frame = pes_frame(0, 0, true, vec![0xA1; 32]);
        let s = open(mux(&three_track_title(forced), &[frame]));
        let [Stream::Video(v), Stream::Audio(a), Stream::Subtitle(t)] = &s.info().streams[..]
        else {
            panic!("{:?}", s.info().streams);
        };
        assert_eq!((v.codec, v.resolution), (Codec::H264, Resolution::R720p));
        assert_eq!(v.label, "Feature");
        assert_eq!((a.codec, a.sample_rate), (Codec::Ac3, SampleRate::S48));
        assert_eq!(a.channels, AudioChannels::Surround51);
        assert_eq!(a.language, "eng");
        assert_eq!(a.label, "English (Dolby Digital 5.1)");
        assert_eq!((t.codec, t.forced), (Codec::DvdSub, forced));
        assert_eq!(t.language, "fra");
    }
}

#[test]
fn container_timing_and_signed_padding_survive_on_their_own_track() {
    for (track, codec_delay_ns, padding) in [
        (0, 5_333_333, -10_666_667),
        (1, 6_500_000, 0),
        (0, 5_333_333, 10_666_667),
    ] {
        let timing = TrackTiming {
            codec_delay_ns,
            seek_preroll_ns: 80_000_000,
        };
        let (out, mut s) = writer(&three_track_title(true));
        s.set_track_timing(track, timing).unwrap();
        let mut frame = pes_frame(0, 0, true, vec![1, 2, 3]);
        frame.discard_padding_ns = padding;
        s.write(&frame).unwrap();
        s.finish().unwrap();

        let mut back = open(out.bytes());
        for i in 0..3 {
            let want = if i == track {
                timing
            } else {
                Default::default()
            };
            assert_eq!(back.track_timing(i), want);
        }
        let frames = drain(&mut back);
        assert_eq!(payloads(&frames), [[1, 2, 3]]);
        assert_eq!(frames[0].discard_padding_ns, padding);
    }
}

#[test]
fn set_track_timing_rejects_bad_tracks_and_late_calls_with_codes() {
    let (_, mut s) = writer(&h264_title([]));
    let timing = TrackTiming {
        codec_delay_ns: 1,
        seek_preroll_ns: 2,
    };
    let e = s.set_track_timing(5, timing).unwrap_err();
    let range = crate::Error::TrackRange {
        track: 5,
        tracks: 1,
    };
    assert_eq!(crate::error::held(&e), Some(range));
    s.write(&pes_frame(0, 0, true, vec![1])).unwrap();
    let e = s.set_track_timing(0, timing).unwrap_err();
    assert_eq!(crate::error::held(&e), Some(crate::Error::HeaderWritten));
}

// ── Scan type and field order ────────────────────────────────

// Sound in front of a video track the disc declares 576i; the first picture's scan goes into the
// header and the majority of all pictures decides at the end.
#[test]
fn the_majority_of_the_pictures_gives_the_scan_type_and_field_order() {
    const P: bool = true;
    const I: bool = false;
    let title = title_of(vec![
        ac3(0x1100),
        Stream::Video(VideoStream {
            resolution: Resolution::R576i,
            frame_rate: FrameRate::F25,
            color_space: ColorSpace::Bt470bg,
            ..video_stream(0x1011, Codec::Mpeg2)
        }),
    ]);
    let interlaced = (Some(1), Some(ebml::FIELD_ORDER_TFF));
    for (scans, want) in [
        (&[P][..], (Some(2), None)),
        (&[I], interlaced),
        (&[P, I, I, I, I, I], interlaced),
        (&[I, P, P, P, P, P], (Some(2), None)),
        // A tie is no majority.
        (&[P, P, I, I], (Some(2), None)),
    ] {
        let (out, mut s) = writer(&title);
        let Mode::Write(WriteMode::Pending(p)) = &s.mode else {
            panic!("the header waits for the video");
        };
        assert_eq!(p.video_track, Some(1));
        s.write(&pes_frame(0, 0, true, vec![0xAA; 16])).unwrap();
        for (i, &progressive) in (0..).zip(scans) {
            let kind = if i == 0 { CodingType::I } else { CodingType::P };
            let frame = Frame {
                coding: Some(mpeg2_pic(kind, true, progressive)),
                ..pes_frame(1, i * 40 * MS, i == 0, vec![0xBB; 16])
            };
            s.write(&frame).unwrap();
        }
        s.finish().unwrap();
        let bytes = out.bytes();
        let flag = header_byte(&bytes, ebml::FLAG_INTERLACED);
        let order = header_byte(&bytes, ebml::FIELD_ORDER);
        assert_eq!((flag, order), want, "{scans:?}");
    }
}

// ── The time 0 of the file ───────────────────────────────────

// The times of the Clusters, in the order of the file.
fn cluster_times(data: &[u8]) -> Vec<u64> {
    let starts = data.windows(4).enumerate();
    starts
        .filter(|(_, w)| *w == [0x1F, 0x43, 0xB6, 0x75])
        .map(|(at, _)| {
            // Behind the ID and a size of 8 bytes stands the Timestamp: E7, size, value.
            let time = &data[at + 12..];
            assert_eq!(time[0], 0xE7);
            let value = &time[2..2 + usize::from(time[1] & 0x0F)];
            value.iter().fold(0u64, |t, &b| (t << 8) | u64::from(b))
        })
        .collect()
}

// The earliest sample of any track is time 0, not the first IDR.
#[test]
fn frames_before_the_first_idr_are_kept_relative_to_the_earliest() {
    let plain = || three_track_title(true);
    // The marks of a DVD run on another clock.
    let mut dvd = plain();
    dvd.content_format = ContentFormat::MpegPs;
    dvd.clips = vec![Clip {
        marks_on_pes_clock: false,
        duration_secs: 9.2,
        ..clip("", 36_000, 450_000)
    }];
    // A Blu-ray clip that starts at 800 ms: what lies before is not part of it.
    let mut blu_ray = plain();
    blu_ray.content_format = ContentFormat::BdTs;
    blu_ray.clips = vec![clip("", 36_000, 0)];
    let early = &[(1, 500), (1, 900), (0, 1000), (1, 1032)][..];
    for (title, times, want) in [
        (
            plain(),
            &[(2, 100), (1, 120), (0, 160), (1, 192)][..],
            [&[60][..], &[20, 92], &[0]],
        ),
        (dvd, early, [&[500], &[0, 400, 532], &[]]),
        (blu_ray, early, [&[100], &[0, 132], &[]]),
        // Further before the IDR than one block reaches.
        (
            plain(),
            &[(1, 0), (1, 4000), (0, 5000)],
            [&[5000], &[0, 4000], &[]],
        ),
    ] {
        // The data is a subtitle unit of 8 bytes.
        let data = vec![0, 8, 0, 4, 0xAA, 0xBB, 0, 4];
        let frame = |&(track, ms): &(usize, i64)| pes_frame(track, ms * MS, true, data.clone());
        let frames: Vec<_> = times.iter().map(frame).collect();
        let bytes = mux(&title, &frames);
        assert!(cluster_times(&bytes).is_sorted());
        let back = read_all(bytes);
        let want = want.map(|ms: &[i64]| ms.iter().map(|t| t * MS).collect::<Vec<_>>());
        assert_eq!([0, 1, 2].map(|t| pts_of(&back, t)), want);
    }
}

#[test]
fn origin_lead_saturates_on_extreme_timestamps() {
    let mut p = PendingMux {
        writer: Box::new(Cursor::new(Vec::new())),
        app: String::new(),
        tracks: Vec::new(),
        timings: Vec::new(),
        video_track: None,
        opening_capture_path: None,
        buffered: vec![(pes_frame(1, i64::MIN / 2, false, vec![1]), None)],
        buffered_bytes: 1,
        origin_lead_ns: 0,
        dropped_pre_origin: 0,
        lost: None,
    };
    p.set_origin(i64::MAX, None);
    assert_eq!(p.origin_lead_ns, i64::MAX);
}

// One sound frame stamped an hour early does not become time 0. A real gap holds the other data
// of the file, so the sound ahead of it stays.
#[test]
fn a_stray_early_sound_frame_does_not_move_the_file() {
    const HOUR: i64 = 3_600 * SEC;
    for (next_byte, stray) in [(4_000, true), (100_000_000, false)] {
        let frames = [
            (1, 0, 0),
            (1, 32 * MS, 2_000),
            (1, HOUR, next_byte),
            (0, HOUR, next_byte + 2_000),
        ]
        .map(|(track, pts, byte)| Frame {
            source: Some(packetizer::SourcePos::at_byte(byte)),
            ..pes_frame(track, pts, true, vec![0xA0; 8])
        });
        let (out, mut s) = writer(&three_track_title(true));
        let lost = packetizer::LostUnits::default();
        s.set_lost(lost.clone());
        for f in &frames {
            s.write(f).unwrap();
        }
        s.finish().unwrap();
        assert_eq!(lost.get(), if stray { 2 } else { 0 });
        let back = read_all(out.bytes());
        assert_eq!(pts_of(&back, 0), [if stray { 0 } else { HOUR }]);
        let sound = pts_of(&back, 1);
        assert_eq!((sound[0], sound.len() == 1), (0, stray));
    }
}

#[test]
fn sound_before_the_in_mark_is_counted_in_the_writers_report() {
    let mut title = three_track_title(true);
    title.clips = vec![clip("", 36_000, 0)];
    let frames = [(1, 500), (1, 900), (0, 1000)]
        .map(|(track, ms)| pes_frame(track, ms * MS, true, vec![1; 8]));
    let (_, events) = crate::testlog::capture(|| mux(&title, &frames));
    let mut said = events.iter();
    let said = said.find(|e| e.message().contains("before the first cluster"));
    assert_eq!(said.and_then(|e| e.field("dropped")), Some("1"));
}

// A damaged time that only the whole title shows is counted at the end.
#[test]
fn what_the_muxer_loses_reaches_the_callers_count() {
    let mut title = h264_title([]);
    title.clips = vec![Clip {
        feed_span: Some((0, 1_000_000)),
        ..clip("", 0, 4_500_000)
    }];
    let (_, mut s) = writer(&title);
    let lost = packetizer::LostUnits::default();
    s.set_lost(lost.clone());
    for i in 0..250i64 {
        let far = if i == 126 { 3_600 * SEC } else { 0 };
        let mut f = pes_frame(0, i * 40 * MS + far, i % 12 == 0, vec![1; 16]);
        f.source = Some(packetizer::SourcePos::at_byte(i as u64 * 100));
        s.write(&f).unwrap();
    }
    s.finish().unwrap();
    // The picture, and the five up to the next keyframe that may be predicted from it.
    assert_eq!(lost.get(), 6);
}

// The diagnostic log is on inside `capture`.
#[test]
fn the_opening_is_captured_beside_the_named_output() {
    let path = std::env::temp_dir().join(format!("fmk-opening-{}.mkv", std::process::id()));
    let options = WriteOptions {
        output_path: Some(&path),
        ..Default::default()
    };
    crate::testlog::capture(|| {
        let out = Box::new(SharedOut::default());
        let mut s = MkvStream::create(out, &h264_title([]), &options).unwrap();
        s.write(&pes_frame(0, 0, true, vec![7; 16])).unwrap();
        s.finish().unwrap();
    });
    let mut side = path.into_os_string();
    side.push(".opening.bin");
    let captured = std::fs::read(&side).unwrap();
    let _ = std::fs::remove_file(&side);
    assert!(captured.ends_with(&[7; 16]));
}

// A sound track whose every packet lies outside the clip is left empty: it is named.
#[test]
fn a_sound_track_emptied_by_the_marks_is_named() {
    let subtitle = Stream::Subtitle(subtitle_stream(0x1200, Codec::Pgs));
    let mut title = h264_title([ac3(0x1100), ac3(0x1101), subtitle]);
    title.clips = vec![clip("", 4_500_000, 9_000_000)];
    let undelivered = |second_sound: bool| {
        let (_, mut s) = writer(&title);
        for t in 100..=110 {
            s.write(&pes_frame(0, t * SEC, true, vec![0xB0; 8]))
                .unwrap();
            s.write(&pes_frame(1, t * SEC, true, vec![0xA0; 8]))
                .unwrap();
        }
        if second_sound {
            s.write(&pes_frame(2, 10 * SEC, true, vec![0xA1; 8]))
                .unwrap();
        }
        s.write(&pes_frame(3, 10 * SEC, true, vec![0x80, 0, 0]))
            .unwrap();
        s.finish().unwrap();
        s.undelivered_streams()
    };
    assert_eq!(undelivered(true), [2]);
    assert!(undelivered(false).is_empty(), "never sent is no loss");
}

// ── PCM ──────────────────────────────────────────────────────

fn audio_master(rate: f64, channels: u64, depth: Option<u64>) -> Vec<u8> {
    let mut children = uint(ebml::CHANNELS, channels);
    children.extend(float(ebml::SAMPLING_FREQUENCY, rate));
    if let Some(depth) = depth {
        children.extend(uint(ebml::BIT_DEPTH, depth));
    }
    el(ebml::AUDIO, &children)
}

// Stereo sound at 48 kHz: one block of `samples` at each of `times` (ms).
fn pcm(codec_id: &str, depth: Option<u64>, times: &[u64], samples: &[u8]) -> MkvStream {
    let track = entry(1, 2, codec_id, &audio_master(48_000.0, 2, depth));
    let blocks = times.iter().flat_map(|&ms| block_at(1, ms, samples));
    open(mkv(&[track], &blocks.collect::<Vec<_>>()))
}

// Sound is handed on as 24-bit big-endian samples.
#[test]
fn pcm_tracks_are_read_as_24_bit_big_endian() {
    for (codec_id, depth, samples, want) in [
        (
            ebml::CODEC_PCM_BE,
            16,
            &[0x12, 0x34, 0xAB, 0xCD][..],
            Some(&[0x12, 0x34, 0, 0xAB, 0xCD, 0][..]),
        ),
        (ebml::CODEC_PCM_BE, 24, &[1, 2, 3], Some(&[1, 2, 3])),
        (
            ebml::CODEC_PCM_LE,
            16,
            &[0x34, 0x12],
            Some(&[0x12, 0x34, 0]),
        ),
        (ebml::CODEC_PCM_LE, 24, &[3, 2, 1], Some(&[1, 2, 3])),
        (ebml::CODEC_PCM_BE, 32, &[1, 2, 3, 4], None),
        ("A_PCM/FLOAT/IEEE", 32, &[1, 2, 3, 4], None),
    ] {
        let mut s = pcm(codec_id, Some(depth), &[0], samples);
        let codec = want.map_or(Codec::Unknown(0), |_| Codec::Lpcm);
        assert_eq!(codecs(&s), [codec], "{codec_id} {depth}");
        if let Some(want) = want {
            assert_eq!(payloads(&drain(&mut s)), [want], "{codec_id} {depth}");
        }
    }
}

// Without a BitDepth the bytes of the blocks over their time tell 16 bits from 24. A track that
// gives no evidence is not presented as LPCM.
#[test]
fn pcm_without_bit_depth_infers_the_depth_from_block_sizes() {
    let (be, le) = (ebml::CODEC_PCM_BE, ebml::CODEC_PCM_LE);
    let pairs = |n| [0x12u8, 0x34].repeat(n);
    let every_2_ms: Vec<u64> = (0..10).map(|i| i * 2).collect();
    let samples_24: Vec<u8> = (0..96 * 2 * 3).map(|i| i as u8).collect();
    // 72 samples take 1.5 ms: one such block alone reads as 24-bit.
    let rounded: Vec<u64> = (0..30).map(|i| i * 3 / 2).collect();
    // A gap is not part of the time the blocks are measured over.
    let gap: Vec<u64> = [0]
        .into_iter()
        .chain((0..20).map(|i| 2000 + 10 * i))
        .collect();
    for (codec_id, times, samples, want) in [
        (be, &every_2_ms[..], samples_24.clone(), Some(samples_24)),
        (
            be,
            &every_2_ms,
            pairs(192),
            Some([0x12, 0x34, 0].repeat(192)),
        ),
        (be, &rounded, pairs(144), Some([0x12, 0x34, 0].repeat(144))),
        (le, &gap, pairs(960), Some([0x34, 0x12, 0].repeat(960))),
        // Two blocks are within the error of their times.
        (be, &[0, 2], pairs(192), None),
        (be, &[0, 2], vec![0; 250], None),
    ] {
        let mut s = pcm(codec_id, None, times, &samples);
        let codec = want.as_ref().map_or(Codec::Unknown(0), |_| Codec::Lpcm);
        assert_eq!(codecs(&s), [codec], "{times:?}");
        if let Some(want) = want {
            assert_eq!(payloads(&drain(&mut s)), vec![want; times.len()]);
        }
    }
}

// SamplingFrequency defaults to 8000 Hz (RFC 9559 5.1.4.1.29.1); only PCM depends on it.
#[test]
fn pcm_without_a_rate_is_read_at_8000_hz() {
    for (codec_id, codec, rate) in [
        (ebml::CODEC_PCM_LE, Codec::Lpcm, Some(8000)),
        (ebml::CODEC_AC3, Codec::Ac3, None),
    ] {
        // 100 ms of 16-bit mono in each block.
        let blocks = (0..10).flat_map(|i| block_at(1, i * 100, &[0; 1600]));
        let track = entry(1, 2, codec_id, &el(ebml::AUDIO, &[]));
        let s = open(mkv(&[track], &blocks.collect::<Vec<_>>()));
        assert_eq!(codecs(&s), [codec]);
        let declared = &s.info().selection_evidence.declared[0];
        assert_eq!(declared.sample_rate_hz, rate);
    }
}

// A video track and a stereo PCM track without a BitDepth.
fn video_and_pcm() -> [Vec<u8>; 2] {
    let pcm = audio_master(48_000.0, 2, None);
    [video_entry(), entry(2, 2, ebml::CODEC_PCM_BE, &pcm)]
}

#[test]
fn a_pcm_track_after_thousands_of_small_blocks_resolves_its_depth() {
    let mut blocks: Vec<u8> = (0..9000).flat_map(|i| block_at(1, i, &[0])).collect();
    let samples = [0x12, 0x34].repeat(192);
    blocks.extend((0..30).flat_map(|i| block_at(2, 9000 + i * 2, &samples)));
    let mut s = open(mkv(&video_and_pcm(), &blocks));
    assert_eq!(codecs(&s)[1], Codec::Lpcm);
    let mut frames = drain(&mut s);
    frames.retain(|f| f.track == 1);
    assert_eq!(payloads(&frames), vec![[0x12, 0x34, 0].repeat(192); 30]);
}

// 250 MiB of video blocks: `open` stops holding them at the byte cap of its read-ahead.
#[test]
fn the_read_ahead_at_open_is_memory_bounded() {
    struct Repeated {
        block: Vec<u8>,
        left: usize,
        at: usize,
    }
    impl Read for Repeated {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.at == self.block.len() && self.left > 0 {
                (self.at, self.left) = (0, self.left - 1);
            }
            let n = (&self.block[self.at..]).read(buf)?;
            self.at += n;
            Ok(n)
        }
    }
    const SIZE: usize = 256 << 10;
    let dts = [video_entry(), entry(2, 2, ebml::CODEC_DTS, &[])];
    let pcm = video_and_pcm();
    let unknown = Codec::Unknown(0);
    // No PCM frame, or one whose size fits 16 and 24 bits: no evidence.
    for (entries, first, cap, codec) in [
        (&pcm, vec![], PCM_PROBE_BYTES, unknown),
        (
            &pcm,
            block_at(2, 0, &[0; 96 * 2 * 3]),
            PCM_PROBE_BYTES,
            unknown,
        ),
        (&dts, vec![], DTS_PROBE_BYTES, Codec::Dts),
    ] {
        let video = Repeated {
            block: block_at(1, 0, &[0; SIZE]),
            left: 999,
            at: 0,
        };
        let start = Cursor::new(mkv(entries, &first));
        let s = MkvStream::open(start.chain(video)).unwrap();
        let Mode::Read(rs) = &s.mode else {
            panic!("expected a read stream");
        };
        let held: usize = rs.pending.iter().map(|f| f.data.len()).sum();
        assert!(held <= cap + SIZE + (1 << 10), "{held}");
        assert_eq!(codecs(&s)[1], codec);
    }
}

// The depth the LPCM parser states in its codec data is the source's.
#[test]
fn lpcm_bit_depth_follows_the_parser_codec_private() {
    let lpcm = || Stream::Audio(audio_stream(0x1100, Codec::Lpcm));
    let mut title = h264_title([lpcm(), lpcm(), lpcm()]);
    title.codec_privates[2] = Some(b"DVLP\x10".to_vec());
    title.codec_privates[3] = Some(b"BDLP\x31\x18".to_vec());
    let (_, s) = writer(&title);
    let depths: Vec<_> = pending_tracks(&s)[1..]
        .iter()
        .map(|t| t.bit_depth)
        .collect();
    assert_eq!(depths, [24, 16, 24]);

    // The same when it comes after `create`.
    let (_, mut s) = writer(&title);
    assert!(s.set_codec_private(1, b"DVLP\x10").unwrap());
    assert_eq!(pending_tracks(&s)[1].bit_depth, 16);
}

// ── The probe ────────────────────────────────────────────────

// Info and Tracks: HEVC video and French TrueHD sound.
fn info_and_tracks(info: &[u8]) -> Vec<u8> {
    let french = string(ebml::LANGUAGE, "fre");
    let tracks = [
        entry(1, 1, ebml::CODEC_HEVC, &[]),
        entry(2, 2, ebml::CODEC_TRUEHD, &french),
    ];
    [el(ebml::INFO, info), el(ebml::TRACKS, &tracks.concat())].concat()
}

#[test]
fn probe_reads_apps_duration_title_and_tracks() {
    let info = [
        uint(ebml::TIMESTAMP_SCALE, 100_000),
        float(ebml::DURATION, 72_000.0),
        string(ebml::MUXING_APP, "freemkv 1.7.7 (gc8e67f1)"),
        string(ebml::WRITING_APP, "other 2.0"),
        string(ebml::TITLE, "Feature"),
    ];
    // A block that claims more bytes than there are: the probe never reads it.
    let cut = cluster(&[&head(ebml::SIMPLE_BLOCK, 4096)]);
    let bytes = segment(&[&info_and_tracks(&info.concat()), &cut]);
    let track = |number, kind, codec_id: &str, language: &str| MkvProbeTrack {
        number,
        kind,
        codec_id: codec_id.into(),
        language: language.into(),
    };
    let tracks = vec![
        // An absent Language is "eng" (RFC 9559).
        track(1, MkvTrackKind::Video, ebml::CODEC_HEVC, "eng"),
        track(2, MkvTrackKind::Audio, ebml::CODEC_TRUEHD, "fre"),
    ];
    let want = MkvProbe {
        muxing_app: Some("freemkv 1.7.7 (gc8e67f1)".into()),
        writing_app: Some("other 2.0".into()),
        duration_secs: Some(7.2),
        title: Some("Feature".into()),
        tracks: tracks.clone(),
        timestamp_scale: 100_000,
        last_cue_secs: None,
    };
    assert_eq!(probe_mkv(&bytes[..]).unwrap(), want);

    let bare = MkvProbe {
        tracks,
        timestamp_scale: 1_000_000,
        ..Default::default()
    };
    assert_eq!(
        probe_mkv(&segment(&[&info_and_tracks(&[])])[..]).unwrap(),
        bare
    );
}

fn cues(ticks: impl IntoIterator<Item = u64>) -> Vec<u8> {
    let cue = |t| el(ebml::CUE_POINT, &uint(ebml::CUE_TIME, t));
    el(
        ebml::CUES,
        &ticks.into_iter().flat_map(cue).collect::<Vec<_>>(),
    )
}

// A SeekHead that gives the Cues a place; its own length does not depend on that place.
fn seek_to_cues(at: u64) -> Vec<u8> {
    let id = el(ebml::SEEK_ID, &ebml::CUES.to_be_bytes());
    let position = el(ebml::SEEK_POSITION, &at.to_be_bytes());
    el(ebml::SEEK_HEAD, &el(ebml::SEEK, &[id, position].concat()))
}

fn last_cue(segment_children: &[&[u8]]) -> io::Result<Option<f64>> {
    let source = Cursor::new(segment(segment_children));
    probe_mkv_with_cues(source).map(|p| p.last_cue_secs)
}

#[test]
fn probe_with_cues_follows_the_seekhead() {
    let (header, cues) = (info_and_tracks(&[]), cues([0, 9_000, 4_000]));
    let cluster = el(ebml::CLUSTER, &[0; 64]);
    let at = (seek_to_cues(0).len() + header.len() + cluster.len()) as u64;
    let found = last_cue(&[&seek_to_cues(at), &header, &cluster, &cues]);
    assert_eq!(found.unwrap(), Some(9.0));
    assert_eq!(last_cue(&[&header, &cues, &cluster]).unwrap(), Some(9.0));
    assert_eq!(last_cue(&[&header, &cluster]).unwrap(), None);
}

// An unfinished or a cut file is an error, not a file without Cues.
#[test]
fn probe_with_cues_rejects_cues_that_are_not_where_they_should_be() {
    let header = info_and_tracks(&[]);
    let cluster = el(ebml::CLUSTER, &[0; 64]);
    let at_cluster = (seek_to_cues(0).len() + header.len()) as u64;
    for at in [0, 1 << 20, u64::MAX, at_cluster] {
        let found = last_cue(&[&seek_to_cues(at), &header, &cluster]);
        assert!(is_invalid(found), "{at}");
    }
    let mut cut = cues([3_000]);
    cut.pop();
    assert!(is_invalid(last_cue(&[&header, &cut])));
}

struct CountReads {
    data: Cursor<Vec<u8>>,
    reads: std::rc::Rc<std::cell::Cell<usize>>,
}

impl Read for CountReads {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reads.set(self.reads.get() + 1);
        self.data.read(buf)
    }
}

impl io::Seek for CountReads {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.data.seek(pos)
    }
}

#[test]
fn the_cue_probe_reads_in_blocks() {
    for (rest, last_cue, most_reads) in [
        (cues(0..2000), Some(1.999), 200),
        // A flood of empty Void elements.
        ([0xEC, 0x80].repeat(20_000), None, 3_000),
    ] {
        let reads = std::rc::Rc::new(std::cell::Cell::new(0));
        let source = CountReads {
            data: Cursor::new(segment(&[&info_and_tracks(&[]), &rest])),
            reads: reads.clone(),
        };
        let probe = probe_mkv_with_cues(source).unwrap();
        assert_eq!(probe.last_cue_secs, last_cue);
        assert!(reads.get() < most_reads, "{} reads", reads.get());
    }
}

#[test]
fn parse_freemkv_version_accepts_freemkv_stamps_only() {
    for (app, want) in [
        ("freemkv 1.7.7 (gc8e67f1)", Some((1, 7, 7))),
        ("freemkv 1.10.0", Some((1, 10, 0))),
        ("freemkv 1.8.0-rc.1 (gabc1234)", Some((1, 8, 0))),
        ("freemkv", None),
        ("freemkv 1.7", None),
        ("freemkv x.7.7", None),
        ("libebml v1.4.4 + libmatroska v1.7.1", None),
        ("mkvmerge v80.0 ('x') 64-bit", None),
    ] {
        assert_eq!(parse_freemkv_version(app), want, "{app}");
    }
}

// ── Chapters and Tags ────────────────────────────────────────

fn atom(ns: u64, name: &str, flags: &[u8]) -> Vec<u8> {
    let display = el(ebml::CHAPTER_DISPLAY, &string(ebml::CHAP_STRING, name));
    let start = uint(ebml::CHAPTER_TIME_START, ns);
    el(ebml::CHAPTER_ATOM, &[&start[..], flags, &display].concat())
}

fn chapters(editions: &[Vec<u8>]) -> MkvStream {
    let chapters = el(ebml::CHAPTERS, &editions.concat());
    assert!(probe_mkv(&mkv(&[video_entry()], &chapters)[..]).is_ok());
    open(mkv(&[video_entry()], &[chapters, cluster(&[])].concat()))
}

fn marks(s: &MkvStream) -> Vec<(f64, &str)> {
    let chapters = s.info().chapters.iter();
    chapters.map(|c| (c.time_secs, &c.name[..])).collect()
}

#[test]
fn chapters_come_from_the_default_edition_without_hidden_and_disabled_ones() {
    let plain = [atom(0, "1", &[]), atom(5_000_000_000, "Two", &[])].concat();
    let plain = el(ebml::EDITION_ENTRY, &plain);
    let s = chapters(std::slice::from_ref(&plain));
    assert_eq!(marks(&s), [(0.0, "1"), (5.0, "Two")]);

    let default = [
        uint(ebml::EDITION_FLAG_DEFAULT, 1),
        atom(0, "keep", &[]),
        atom(1, "hidden", &uint(ebml::CHAPTER_FLAG_HIDDEN, 1)),
        atom(2, "off", &uint(ebml::CHAPTER_FLAG_ENABLED, 0)),
        atom(3_000_000_000, "on", &uint(ebml::CHAPTER_FLAG_ENABLED, 1)),
    ];
    let s = chapters(&[plain, el(ebml::EDITION_ENTRY, &default.concat())]);
    assert_eq!(marks(&s), [(0.0, "keep"), (3.0, "on")]);
}

// A name that is not UTF-8 leaves the chapter its number; an oversized one drops the element.
#[test]
fn malformed_chapters_still_open_and_mux() {
    let long = vec![b'a'; MAX_STRING_LEN as usize + 1];
    for (name, want) in [(&[0xFF, 0xFE][..], &[(0.0, "1")][..]), (&long, &[])] {
        let display = el(ebml::CHAPTER_DISPLAY, &el(ebml::CHAP_STRING, name));
        let start = uint(ebml::CHAPTER_TIME_START, 0);
        let atom = el(ebml::CHAPTER_ATOM, &[start, display].concat());
        let mut s = chapters(&[el(ebml::EDITION_ENTRY, &atom)]);
        assert_eq!(marks(&s), want);
        assert!(s.read().unwrap().is_none());
    }
}

#[test]
fn chapters_past_a_limit_are_reported() {
    let (body, events) = crate::testlog::capture(|| {
        read_chapters_buf(&mut io::repeat(0), MAX_CHAPTERS_BYTES + 1).unwrap()
    });
    assert!(body.is_empty());
    assert_eq!(warnings(&events, "hapters"), 1, "a too large element");

    let atoms = atom(0, "x", &[]).repeat(MAX_CHAPTERS + 1);
    let edition = el(ebml::EDITION_ENTRY, &atoms);
    let (chapters, events) = crate::testlog::capture(|| parse_chapters(&edition).unwrap());
    assert_eq!(chapters.len(), MAX_CHAPTERS);
    assert_eq!(warnings(&events, "hapters"), 1, "too many marks");
}

#[test]
fn truncated_tags_before_cluster_still_opens() {
    let tags = [head(ebml::TAGS, 1000), vec![0; 10]].concat();
    let bytes = mkv(&[video_entry()], &tags);
    assert!(probe_mkv(&bytes[..]).is_ok());
    assert_eq!(open(bytes).info().streams.len(), 1);
}

// ── Languages and the default sound track ────────────────────

// Every code names its ISO 639-2/T code: the bibliographic and the withdrawn ones discs carry,
// two-letter codes and tags. A specific code keeps its own name; an unknown one stays itself.
#[test]
fn canonical_audio_lang_maps_every_code_to_one_name() {
    for (code, want) in [
        ("alb", "sqi"),
        ("arm", "hye"),
        ("baq", "eus"),
        ("bur", "mya"),
        ("chi", "zho"),
        ("cze", "ces"),
        ("dut", "nld"),
        ("fre", "fra"),
        ("geo", "kat"),
        ("ger", "deu"),
        ("gre", "ell"),
        ("ice", "isl"),
        ("mac", "mkd"),
        ("mao", "mri"),
        ("may", "msa"),
        ("mol", "ron"),
        ("rum", "ron"),
        ("per", "fas"),
        ("scc", "srp"),
        ("scr", "hrv"),
        ("slo", "slk"),
        ("tib", "bod"),
        ("wel", "cym"),
        ("nb", "nob"),
        ("mo", "ron"),
        ("de-DE", "deu"),
        ("pt_BR", "por"),
        ("qaa", "qaa"),
        ("und", ""),
    ] {
        assert_eq!(canonical_audio_lang(code), want, "{code}");
        assert_eq!(canonical_audio_lang(&code.to_ascii_uppercase()), want);
        assert_eq!(canonical_audio_lang(want), want);
    }
    for (code, general) in [
        ("cmn", "zho"),
        ("yue", "zho"),
        ("nob", "nor"),
        ("nno", "nor"),
    ] {
        assert_eq!(canonical_audio_lang(code), code);
        assert!(language::same_language(code, general), "{code}");
    }
}

fn default_flags(s: &MkvStream, kind: u64) -> Vec<bool> {
    let of_kind = pending_tracks(s).iter().filter(|t| t.track_type == kind);
    of_kind.map(|t| t.is_default).collect()
}

// The default flag of each sound track, given as (language, secondary, purpose).
fn audio_defaults(audio: &[(&str, bool, LabelPurpose)], wanted: Option<&str>) -> Vec<bool> {
    let streams = audio.iter().zip(0x1100..).map(|(track, pid)| {
        let (language, secondary, purpose) = *track;
        Stream::Audio(AudioStream {
            language: language.into(),
            secondary,
            purpose,
            ..audio_stream(pid, Codec::Ac3)
        })
    });
    let options = WriteOptions {
        default_audio_language: wanted,
        ..Default::default()
    };
    let out = Box::new(SharedOut::default());
    let s = MkvStream::create(out, &h264_title(streams), &options).unwrap();
    default_flags(&s, ebml::TRACK_TYPE_AUDIO)
}

#[test]
fn only_the_first_video_and_first_audio_track_are_default() {
    let video = || Stream::Video(video_stream(0x1011, Codec::H264));
    let (_, s) = writer(&title_of(vec![video(), video(), ac3(0x1100), ac3(0x1101)]));
    for kind in [ebml::TRACK_TYPE_VIDEO, ebml::TRACK_TYPE_AUDIO] {
        assert_eq!(default_flags(&s, kind), [true, false]);
    }
}

#[test]
fn the_wanted_language_takes_a_main_track_only() {
    let audio = [
        ("eng", false, LabelPurpose::Normal),
        ("deu", false, LabelPurpose::Commentary),
        ("deu", true, LabelPurpose::Normal),
        ("deu", false, LabelPurpose::Normal),
    ];
    for wanted in [None, Some("jpn")] {
        let flags = audio_defaults(&audio, wanted);
        assert_eq!(flags, [true, false, false, false], "{wanted:?}");
    }
    for wanted in ["de", "ger", "deu", "de-DE"] {
        let flags = audio_defaults(&audio, Some(wanted));
        assert_eq!(flags, [false, false, false, true], "{wanted}");
    }
}

// Where no wanted language decides, a track beside the main programme gives way to the first
// normal one; a title without one keeps its first track.
#[test]
fn the_default_audio_flag_skips_a_leading_track_that_is_not_the_main_programme() {
    for leading in [LabelPurpose::Commentary, LabelPurpose::Descriptive] {
        let audio = [
            ("eng", false, leading),
            ("eng", true, LabelPurpose::Normal),
            ("eng", false, LabelPurpose::Normal),
            ("deu", false, LabelPurpose::Normal),
        ];
        for wanted in [None, Some("jpn"), Some("und")] {
            let flags = audio_defaults(&audio, wanted);
            assert_eq!(flags, [false, false, true, false], "{wanted:?}");
        }
        let flags = audio_defaults(&audio, Some("de"));
        assert_eq!(flags, [false, false, false, true]);
    }
    let no_programme = [
        ("eng", false, LabelPurpose::Commentary),
        ("deu", false, LabelPurpose::Descriptive),
    ];
    assert_eq!(audio_defaults(&no_programme, None), [true, false]);
}

#[test]
fn a_requested_default_audio_language_prefers_its_exact_code() {
    for (languages, wanted, flags) in [
        // The exact code, wherever it is listed.
        (["cmn", "yue"], "yue", [false, true]),
        (["zho", "yue"], "yue", [false, true]),
        (["nob", "nno"], "nno", [false, true]),
        (["nob", "nno"], "nn-NO", [false, true]),
        (["cmn", "zho"], "chi", [false, true]),
        (["cmn", "chi"], "zh", [false, true]),
        // Another specific code is no match: Cantonese does not flag Mandarin.
        (["eng", "cmn"], "yue", [true, false]),
        (["eng", "nob"], "nno", [true, false]),
        // Without the exact code the general language answers, both ways.
        (["eng", "zho"], "yue", [false, true]),
        (["eng", "cmn"], "zho", [false, true]),
        (["eng", "nno"], "no", [false, true]),
    ] {
        let audio = languages.map(|l| (l, false, LabelPurpose::Normal));
        let got = audio_defaults(&audio, Some(wanted));
        assert_eq!(got, flags, "{languages:?} {wanted}");
    }
}

// ── Remux: what the source container declares ────────────────

// A writer for the title that `source` holds.
fn remux(source: Vec<u8>) -> (SharedOut, MkvStream) {
    writer(open(source).info())
}

#[test]
fn a_remux_keeps_the_sources_default_audio_track() {
    for (second, want) in [(1, [false, true]), (0, [true, false])] {
        let (_, s) = remux(mkv(
            &[
                video_entry(),
                entry(2, 2, ebml::CODEC_AC3, &uint(ebml::FLAG_DEFAULT, 0)),
                entry(3, 2, ebml::CODEC_AC3, &uint(ebml::FLAG_DEFAULT, second)),
            ],
            &[],
        ));
        assert_eq!(default_flags(&s, ebml::TRACK_TYPE_AUDIO), want);
    }
}

// An H.264 source with these children in its Video master.
fn video_source(children: &[(u32, u64)]) -> Vec<u8> {
    let children = children.iter().flat_map(|&(id, v)| uint(id, v));
    let video = el(ebml::VIDEO, &children.collect::<Vec<_>>());
    mkv(&[entry(1, 1, ebml::CODEC_H264, &video)], &[])
}

// Pixel width and height, then display width and height, of the first track.
fn written_size(s: &MkvStream) -> (u32, u32, u32, u32) {
    let t = &pending_tracks(s)[0];
    (
        t.pixel_width,
        t.pixel_height,
        t.display_width,
        t.display_height,
    )
}

#[test]
fn a_remux_declares_the_sources_coded_size() {
    for ((width, height), display, want) in [
        ((1920, 800), None, (1920, 800, 1920, 800)),
        ((1280, 544), None, (1280, 544, 1280, 544)),
        ((1440, 1080), Some((1920, 1080)), (1440, 1080, 1920, 1080)),
        ((1920, 1088), None, (1920, 1088, 1920, 1088)),
        ((720, 576), Some((1024, 576)), (720, 576, 1024, 576)),
    ] {
        let mut video = vec![(ebml::PIXEL_WIDTH, width), (ebml::PIXEL_HEIGHT, height)];
        if let Some((width, height)) = display {
            video.extend([(ebml::DISPLAY_WIDTH, width), (ebml::DISPLAY_HEIGHT, height)]);
        }
        let (_, s) = remux(video_source(&video));
        assert_eq!(written_size(&s), want);
    }
}

#[test]
fn a_remux_keeps_the_sources_field_order_unless_it_is_progressive() {
    for (flag, order, want) in [(1, 1, Some(1)), (1, 6, Some(6)), (2, 1, None)] {
        let (out, mut s) = remux(video_source(&[
            (ebml::PIXEL_WIDTH, 1920),
            (ebml::PIXEL_HEIGHT, 1080),
            (ebml::FLAG_INTERLACED, flag),
            (ebml::FIELD_ORDER, order),
        ]));
        s.write(&pes_frame(0, 0, true, vec![0x65, 0x88])).unwrap();
        s.finish().unwrap();
        let bytes = out.bytes();
        let written = header_byte(&bytes, ebml::FLAG_INTERLACED);
        assert_eq!(written.map(u64::from), Some(flag));
        assert_eq!(header_byte(&bytes, ebml::FIELD_ORDER), want);
    }
}

#[test]
fn an_unusual_rate_and_channel_count_survive_a_remux() {
    for (codec_id, audio, data, want) in [
        (
            ebml::CODEC_AC3,
            audio_master(32_000.0, 2, None),
            vec![0x0B, 0x77],
            float(ebml::SAMPLING_FREQUENCY, 32_000.0),
        ),
        (
            ebml::CODEC_PCM_LE,
            audio_master(48_000.0, 10, Some(16)),
            vec![0; 30],
            uint(ebml::CHANNELS, 10),
        ),
    ] {
        let (out, mut s) = remux(mkv(&[entry(1, 2, codec_id, &audio)], &[]));
        s.write(&pes_frame(0, 0, true, data)).unwrap();
        s.finish().unwrap();
        let bytes = out.bytes();
        assert!(bytes.windows(want.len()).any(|w| w == want), "{codec_id}");
    }
}

// A FLAC track comes back as FLAC with its STREAMINFO.
#[test]
fn a_flac_track_survives_an_mkv_to_mkv_remux() {
    let private = Some(b"fLaC\x80\x00\x00\x22streaminfo".to_vec());
    let mut title = title_of(vec![Stream::Audio(audio_stream(0x1100, Codec::Flac))]);
    title.codec_privates = vec![private.clone()];
    for _pass in 0..2 {
        let frame = pes_frame(0, 0, true, vec![0xFF, 0xF8, 0x69, 0x08]);
        let s = open(mux(&title, &[frame]));
        assert_eq!(codecs(&s), [Codec::Flac]);
        assert_eq!(s.codec_private(0), private);
        title = s.info().clone();
        title.codec_privates = vec![s.codec_private(0)];
    }
}

fn avcc_of_mbs(width_mbs: u32, height_map_units: u32) -> Vec<u8> {
    use packetizer::decode_ts::test_es::{H264Sps, avcc};
    let sps = H264Sps {
        width_mbs,
        height_map_units,
        ..Default::default()
    };
    avcc(&sps.nal())
}

// A known size and shape are written; where the shape is not known the nominal size stays.
#[test]
fn a_track_states_the_size_its_codec_data_gives() {
    use titles::Resolution::{R576i, R1080i, R1080p, R2160p};
    const FULL: (u32, u32, u32, u32) = (1920, 1080, 1920, 1080);
    const ANAMORPHIC: (u32, u32, u32, u32) = (1440, 1080, 1920, 1080);
    let sps = packetizer::decode_ts::test_es::hevc_sps(0, &[(1, 0, 0)]);
    let sps_size = (sps.len() as u16).to_be_bytes();
    let hvcc = [&[0; 22][..], &[1, 0x21, 0, 1], &sps_size, &sps].concat();
    let mpeg2_1440 = vec![
        0, 0, 1, 0xB3, 0x5A, 0x04, 0x38, 0x31, 0xFF, 0xFF, 0xE0, 0x18,
    ];
    let mpeg2_sd = vec![
        0, 0, 1, 0xB3, 0x2D, 0x02, 0x40, 0x23, 0xFF, 0xFF, 0xE0, 0x18,
    ];
    let vc1_1440 = vec![0, 0, 1, 0x0F, 0xC1, 0x11, 0x2C, 0xF2, 0x1B];
    let avc = avcc_of_mbs;
    let wide = Some((12, 5));
    let sd = (720, 576, 1024, 576);
    for (row, (codec, resolution, display_aspect, private, want)) in [
        (
            Codec::H264,
            R1080p,
            wide,
            avc(120, 50),
            (1920, 800, 1920, 800),
        ),
        (Codec::H264, R1080p, None, avc(90, 68), ANAMORPHIC),
        (Codec::Hevc, R2160p, None, hvcc, FULL),
        (Codec::Mpeg2, R1080i, None, mpeg2_1440, ANAMORPHIC),
        (Codec::Vc1, R1080p, None, vc1_1440, ANAMORPHIC),
        (Codec::H264, R1080p, None, avc(120, 50), FULL),
        (Codec::H264, R1080p, None, avc(120, 68), FULL),
        (Codec::H264, R1080p, None, avc(60, 68), FULL),
        (Codec::Mpeg2, R576i, Some((16, 9)), mpeg2_sd.clone(), sd),
        (Codec::Mpeg2, R1080i, None, mpeg2_sd, FULL),
    ]
    .into_iter()
    .enumerate()
    {
        let mut title = title_of(vec![Stream::Video(VideoStream {
            resolution,
            display_aspect,
            ..video_stream(0x1011, codec)
        })]);
        title.codec_privates = vec![Some(private)];
        assert_eq!(written_size(&writer(&title).1), want, "row {row}");
    }

    // The codec data may also come after the title.
    let (_, mut s) = writer(&title_of(vec![Stream::Video(video_stream(
        0x1011,
        Codec::H264,
    ))]));
    assert!(s.set_codec_private(0, &avcc_of_mbs(90, 68)).unwrap());
    assert_eq!(written_size(&s), ANAMORPHIC);
}
