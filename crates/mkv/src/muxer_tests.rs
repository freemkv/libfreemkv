use super::block::{
    BlockExtras, GROUP_BYTES, MAX_BLOCK_REL, PGS_OPEN_END_TICKS, SPU_DELAY_NS,
    VOBSUB_OPEN_END_TICKS, block_ts, monotonic_ts, track_vint, vobsub_display_ns,
};
use super::color::dolby_vision_config;
use super::*;
use packetizer::test_util::pes_frame;
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use titles::cicp::*;
use titles::test_util::{self as parts, video_stream};
use titles::{AudioStream, ColorSpace, HdrFormat, Resolution, SubtitleStream, VideoStream};

// ── Tracks ──

/// Not written by the muxer: the tests assert its absence.
const DEFAULT_DECODED_FIELD_DURATION: u32 = 0x23_4E7A;

/// H.264 1080p23.976, without colour metadata.
fn make_video_track() -> MkvTrack {
    MkvTrack {
        codec_private: Some(vec![0x00, 0x01, 0x02, 0x03]),
        colour_matrix: 0,
        colour_transfer: 0,
        colour_primaries: 0,
        colour_range: 0,
        ..MkvTrack::video(&video_stream(0xE0, Codec::H264))
    }
}

/// English 5.1 AC-3 at 48 kHz, named "English".
fn make_audio_track() -> MkvTrack {
    MkvTrack {
        name: "English".into(),
        ..MkvTrack::audio(&audio_stream(Codec::Ac3))
    }
}

fn audio_stream(codec: Codec) -> AudioStream {
    AudioStream {
        channels: titles::AudioChannels::Surround51,
        ..parts::audio_stream(0x1100, codec)
    }
}

/// A PGS subtitle track with the disc's forced flag.
fn pgs_subtitle_track(pid: u16, forced: bool) -> MkvTrack {
    MkvTrack::subtitle(&SubtitleStream {
        forced,
        ..parts::subtitle_stream(pid, Codec::Pgs)
    })
}

fn make_subtitle_track() -> MkvTrack {
    pgs_subtitle_track(0x1200, false)
}

// ── Writing ──

/// Lets a test read the bytes after `finish()` consumed the muxer.
struct SharedWriter(Arc<Mutex<Cursor<Vec<u8>>>>);
impl Write for SharedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.lock().unwrap().flush()
    }
}
impl Seek for SharedWriter {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.0.lock().unwrap().seek(pos)
    }
}

/// The bytes written before the first frame.
fn header_of(tracks: &[MkvTrack]) -> Vec<u8> {
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), tracks, None, 60.0, &[]).unwrap();
    muxer.writer.into_inner()
}

/// The finished file, its frames put by `write`. A `duration_secs` of 0 declares none.
fn finished_file(
    tracks: &[MkvTrack],
    duration_secs: f64,
    chapters: &[Chapter],
    write: impl FnOnce(&mut MkvMuxer<SharedWriter>),
) -> Vec<u8> {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, tracks, None, duration_secs, chapters).unwrap();
    write(&mut muxer);
    muxer.finish().unwrap();
    shared.lock().unwrap().clone().into_inner()
}

/// The finished file of `(track, PTS in ns, keyframe, data)` frames, and how many it holds.
fn mux_to_bytes(
    tracks: &[MkvTrack],
    chapters: &[Chapter],
    frames: &[(usize, i64, bool, Vec<u8>)],
) -> (Vec<u8>, u64) {
    let mut count = 0;
    let data = finished_file(tracks, 0.0, chapters, |m| {
        for (track, pts, key, data) in frames {
            m.write_frame(*track, *pts, *key, data, None, None).unwrap();
        }
        count = m.frame_count;
    });
    (data, count)
}

/// `(track, PTS in ns, keyframe, data, duration in ns)`.
type DurFrame = (usize, i64, bool, Vec<u8>, Option<u64>);

fn mux_with_durations(tracks: &[MkvTrack], frames: &[DurFrame]) -> Vec<u8> {
    finished_file(tracks, 0.0, &[], |m| {
        for (track, pts, key, data, duration) in frames {
            m.write_frame(*track, *pts, *key, data, *duration, None)
                .unwrap();
        }
    })
}

/// 24 fps video (track 0, a keyframe every `gop_secs`) interleaved with 48 kHz sound (track 1,
/// 1024 samples a frame).
fn frames_for(duration_secs: f64, gop_secs: f64) -> Vec<(usize, i64, bool, Vec<u8>)> {
    const VIDEO_NS: i64 = 1_000_000_000 / 24;
    const AUDIO_NS: i64 = 1024 * 1_000_000_000 / 48_000;
    let end = (duration_secs * 1_000_000_000.0) as i64;
    let gop = (gop_secs * 24.0).round() as i64;
    let video = (0i64..).map(|i| (0, i * VIDEO_NS, i % gop == 0, vec![0xAB; 64]));
    let audio = (0i64..).map(|i| (1, i * AUDIO_NS, true, vec![0xCD; 32]));
    let mut frames: Vec<_> = video.take_while(|f| f.1 < end).collect();
    frames.extend(audio.take_while(|f| f.1 < end));
    frames.sort_by_key(|f| f.1);
    frames
}

// ── Parsing ──

/// The offset of the first bytes that equal the EBML ID, wherever they are.
fn find_id(data: &[u8], id: u32) -> Option<usize> {
    let bytes = id.to_be_bytes();
    let needle = &bytes[(id.leading_zeros() / 8) as usize..];
    data.windows(needle.len()).position(|w| w == needle)
}

/// The offsets of the Segment and of its body, which follows a 4-byte ID and an 8-byte size.
fn locate_segment(data: &[u8]) -> (usize, usize) {
    let at = find_id(data, ebml::SEGMENT).expect("a Segment");
    (at, at + 4 + 8)
}

/// `(ID, offset of the body, size of the body)` of each direct child of a master's body.
fn master_children(data: &[u8], body_start: usize, body_size: usize) -> Vec<(u32, usize, u64)> {
    let mut out = Vec::new();
    let mut cursor = Cursor::new(&data[body_start..body_start + body_size]);
    while (cursor.position() as usize) < body_size {
        let Ok((id, size, _)) = ebml::read_element_header(&mut cursor) else {
            break;
        };
        out.push((id, body_start + cursor.position() as usize, size));
        cursor.seek(io::SeekFrom::Current(size as i64)).unwrap();
    }
    out
}

/// [`master_children`] of the Segment.
fn segment_children(data: &[u8]) -> Vec<(u32, usize, u64)> {
    let (_, start) = locate_segment(data);
    master_children(data, start, data.len() - start)
}

/// The body `(offset, size)` of the first direct child `id` of a master's body.
fn find_child(data: &[u8], (start, size): (usize, usize), id: u32) -> Option<(usize, usize)> {
    let children = master_children(data, start, size);
    let (_, at, len) = children.into_iter().find(|c| c.0 == id)?;
    Some((at, len as usize))
}

fn child_uint(data: &[u8], master: (usize, usize), id: u32) -> Option<u64> {
    let (at, len) = find_child(data, master, id)?;
    ebml::read_uint_val(&mut &data[at..], len).ok()
}

/// [`find_child`] of the Segment.
fn segment_child(data: &[u8], id: u32) -> (usize, usize) {
    let (_, start) = locate_segment(data);
    find_child(data, (start, data.len() - start), id).unwrap_or_else(|| panic!("no 0x{id:X}"))
}

/// The body `(offset, size)` of every TrackEntry.
fn track_entries(data: &[u8]) -> Vec<(usize, usize)> {
    let (start, size) = segment_child(data, ebml::TRACKS);
    let entries = master_children(data, start, size).into_iter();
    entries
        .filter(|c| c.0 == ebml::TRACK_ENTRY)
        .map(|(_, at, len)| (at, len as usize))
        .collect()
}

fn first_track_entry(data: &[u8]) -> (usize, usize) {
    track_entries(data)[0]
}

/// `(offset of the body, size of the body, timestamp in ticks)` of every Cluster.
fn find_clusters(data: &[u8]) -> Vec<(usize, u64, u64)> {
    let clusters = segment_children(data).into_iter();
    clusters
        .filter(|c| c.0 == ebml::CLUSTER)
        .map(|(_, start, size)| {
            let (id, at, len) = master_children(data, start, size as usize)[0];
            assert_eq!(id, ebml::CLUSTER_TIMESTAMP, "a Cluster starts with it");
            let ticks = ebml::read_uint_val(&mut &data[at..], len as usize).unwrap();
            (start, size, ticks)
        })
        .collect()
}

/// `(time, track, Cluster position)` of every CuePoint.
fn parse_cues(data: &[u8]) -> Vec<(u64, u64, u64)> {
    let (start, size) = segment_child(data, ebml::CUES);
    let points = master_children(data, start, size).into_iter();
    points
        .map(|(id, at, len)| {
            assert_eq!(id, ebml::CUE_POINT);
            let point = (at, len as usize);
            let place = find_child(data, point, ebml::CUE_TRACK_POSITIONS).unwrap();
            (
                child_uint(data, point, ebml::CUE_TIME).unwrap(),
                child_uint(data, place, ebml::CUE_TRACK).unwrap(),
                child_uint(data, place, ebml::CUE_CLUSTER_POSITION).unwrap(),
            )
        })
        .collect()
}

/// `(ID, position)` of every Seek entry; one that `finish()` voided is skipped.
fn parse_seekhead(data: &[u8]) -> Vec<(u32, u64)> {
    let (start, size) = segment_child(data, ebml::SEEK_HEAD);
    let entries = master_children(data, start, size).into_iter();
    entries
        .filter(|c| c.0 != ebml::VOID)
        .map(|(id, at, len)| {
            assert_eq!(id, ebml::SEEK);
            let uint = |id| child_uint(data, (at, len as usize), id).unwrap();
            (uint(ebml::SEEK_ID) as u32, uint(ebml::SEEK_POSITION))
        })
        .collect()
}

/// The first DURATION element's value, in ticks.
fn find_duration_ticks(data: &[u8]) -> Option<f64> {
    let at = data.windows(3).position(|w| w == [0x44, 0x89, 0x88])?;
    let value = data.get(at + 3..at + 11)?;
    Some(f64::from_be_bytes(value.try_into().unwrap()))
}

/// One block: a SimpleBlock, or a BlockGroup's Block with what stands beside it.
struct BlockGroupInfo {
    grouped: bool,
    cluster_ts: i64,
    /// The 1-based TrackNumber.
    track: u64,
    rel_ts: i16,
    flags: u8,
    data: Vec<u8>,
    /// BlockDuration in ticks, 0 when absent.
    duration: u64,
    /// ReferenceBlock in ticks. A BlockGroup without one holds a keyframe.
    reference: Option<i64>,
}

/// Every block in file order.
fn all_blocks(data: &[u8]) -> Vec<BlockGroupInfo> {
    let mut out = Vec::new();
    for (start, size, cluster_ts) in find_clusters(data) {
        for (id, at, len) in master_children(data, start, size as usize) {
            let body = (at, len as usize);
            let (group, block) = match id {
                ebml::SIMPLE_BLOCK => (None, body),
                ebml::BLOCK_GROUP => (Some(body), find_child(data, body, ebml::BLOCK).unwrap()),
                _ => continue,
            };
            let block = &data[block.0..block.0 + block.1];
            let (track, rest) = match block[0] {
                b @ 0x80.. => (u64::from(b & 0x7F), &block[1..]),
                b => (
                    (u64::from(b & 0x3F) << 8) | u64::from(block[1]),
                    &block[2..],
                ),
            };
            let reference = group.and_then(|g| find_child(data, g, ebml::REFERENCE_BLOCK));
            out.push(BlockGroupInfo {
                grouped: group.is_some(),
                cluster_ts: cluster_ts as i64,
                track,
                rel_ts: i16::from_be_bytes([rest[0], rest[1]]),
                flags: rest[2],
                data: rest[3..].to_vec(),
                duration: group
                    .and_then(|g| child_uint(data, g, ebml::BLOCK_DURATION))
                    .unwrap_or(0),
                reference: reference.map(|(at, len)| {
                    let bytes = &data[at..at + len];
                    let sign: i64 = if bytes[0] & 0x80 != 0 { -1 } else { 0 };
                    bytes.iter().fold(sign, |v, &b| (v << 8) | i64::from(b))
                }),
            });
        }
    }
    out
}

fn all_block_groups(data: &[u8]) -> Vec<BlockGroupInfo> {
    let mut blocks = all_blocks(data);
    blocks.retain(|b| b.grouped);
    blocks
}

fn simple_blocks(data: &[u8]) -> impl Iterator<Item = BlockGroupInfo> {
    all_blocks(data).into_iter().filter(|b| !b.grouped)
}

/// `(Cluster timestamp, offset in it, sum of both)` of every SimpleBlock, in ticks.
fn all_block_timestamps(data: &[u8]) -> Vec<(i64, i16, i64)> {
    simple_blocks(data)
        .map(|b| (b.cluster_ts, b.rel_ts, b.cluster_ts + i64::from(b.rel_ts)))
        .collect()
}

/// The TrackNumber of every SimpleBlock.
fn all_simple_block_tracks(data: &[u8]) -> Vec<u64> {
    simple_blocks(data).map(|b| b.track).collect()
}

/// Every frame, by this crate's own reader.
fn read_back(data: Vec<u8>) -> Vec<packetizer::Frame> {
    let mut source = crate::MkvStream::open(Cursor::new(data)).unwrap();
    std::iter::from_fn(|| packetizer::FrameSource::read(&mut source).unwrap()).collect()
}

/// Checks that each Cluster has one cue, in order, at its time and place. Returns the tracks
/// the cues name.
fn check_cues(data: &[u8]) -> Vec<u64> {
    let (_, segment) = locate_segment(data);
    let cues = parse_cues(data);
    let cued: Vec<_> = (cues.iter())
        .map(|&(time, _, pos)| (time, segment + pos as usize))
        .collect();
    let clusters: Vec<_> = (find_clusters(data).iter())
        .map(|&(body, _, ticks)| (ticks, body - 4 - 8))
        .collect();
    assert_eq!(cued, clusters);
    cues.iter().map(|c| c.1).collect()
}

/// Checks that the SeekHead comes first and points at `want`, in that order, and that the
/// file holds no other element a SeekHead can name.
fn check_seekhead(data: &[u8], want: &[u32]) {
    let children = segment_children(data);
    assert_eq!(children[0].0, ebml::SEEK_HEAD);
    let (_, segment) = locate_segment(data);
    let entries = parse_seekhead(data);
    let ids: Vec<u32> = entries.iter().map(|e| e.0).collect();
    assert_eq!(ids, want);
    for (id, pos) in entries {
        let at = &mut &data[segment + pos as usize..];
        let (found, _, _) = ebml::read_element_header(at).unwrap();
        assert_eq!(found, id, "the entry of 0x{id:X}");
    }
    for id in [ebml::CHAPTERS, ebml::CUES, ebml::TAGS] {
        let written = children.iter().any(|c| c.0 == id);
        assert_eq!(written, want.contains(&id), "0x{id:X}");
    }
}

// ── Track definitions and headers ──

// 16:9 PAL DVD: the coded 720x576 is not square-pixel.
#[test]
fn an_anamorphic_track_displays_at_its_aspect() {
    for (display_aspect, want) in [(Some((16, 9)), (1024, 576)), (None, (720, 576))] {
        let t = MkvTrack::video(&VideoStream {
            resolution: Resolution::R576i,
            display_aspect,
            ..video_stream(0xE0, Codec::Mpeg2)
        });
        assert_eq!((t.pixel_width, t.pixel_height), (720, 576));
        assert_eq!((t.display_width, t.display_height), want);
    }
}

// The colour measured in the bitstream wins over the disc's, HDR transfer included. An unknown
// one is "unspecified" (2), never 0.
#[test]
fn a_track_takes_the_measured_colour_else_the_disc_s() {
    let bt709 = titles::MeasuredCicp {
        matrix: CICP_MATRIX_BT709,
        transfer: CICP_TRANSFER_BT709,
        primaries: CICP_PRIMARIES_BT709,
        range: COLOUR_RANGE_LIMITED,
    };
    for (color_space, hdr, measured_cicp, want) in [
        (
            ColorSpace::Bt2020,
            HdrFormat::Hdr10,
            None,
            (
                CICP_MATRIX_BT2020NC,
                CICP_TRANSFER_PQ,
                CICP_PRIMARIES_BT2020,
            ),
        ),
        (
            ColorSpace::Bt2020,
            HdrFormat::Hdr10,
            Some(bt709),
            (CICP_MATRIX_BT709, CICP_TRANSFER_BT709, CICP_PRIMARIES_BT709),
        ),
        (
            ColorSpace::Unknown,
            HdrFormat::Sdr,
            None,
            (
                CICP_MATRIX_UNSPECIFIED,
                CICP_TRANSFER_UNSPECIFIED,
                CICP_PRIMARIES_UNSPECIFIED,
            ),
        ),
    ] {
        let t = MkvTrack::video(&VideoStream {
            color_space,
            hdr,
            measured_cicp,
            ..video_stream(0xE0, Codec::Hevc)
        });
        assert_eq!(
            (t.colour_matrix, t.colour_transfer, t.colour_primaries),
            want
        );
        assert_eq!(t.colour_range, COLOUR_RANGE_LIMITED);
    }
}

// Without BitDepth players assume 16 bits. The LPCM parser's codec_private is for a Blu-ray
// remux; A_PCM defines no CodecPrivate.
#[test]
fn an_lpcm_track_states_24_bits_and_no_codec_private() {
    let data = header_of(&[MkvTrack {
        codec_private: Some(vec![0x91]),
        ..MkvTrack::audio(&audio_stream(Codec::Lpcm))
    }]);
    let entry = first_track_entry(&data);
    let audio = find_child(&data, entry, ebml::AUDIO).unwrap();
    assert_eq!(child_uint(&data, audio, ebml::BIT_DEPTH), Some(24));
    assert_eq!(find_child(&data, entry, ebml::CODEC_PRIVATE), None);
}

#[test]
fn a_sound_track_of_which_nothing_is_known_has_no_audio_element() {
    let track = MkvTrack {
        codec_id: ebml::CODEC_AAC,
        sample_rate: 0.0,
        channels: 0,
        bit_depth: 0,
        ..make_audio_track()
    };
    assert!(track_path_body(&header_of(&[track]), &[ebml::AUDIO]).is_none());
}

// A_DTS is the one registered ID of the DTS family: strict parsers refuse A_DTS/MA.
#[test]
fn every_codec_gets_its_registered_codec_id() {
    for (codec, want) in [
        (Codec::H264, "V_MPEG4/ISO/AVC"),
        (Codec::Hevc, "V_MPEGH/ISO/HEVC"),
        (Codec::Vc1, "V_MS/VFW/FOURCC"),
        (Codec::Mpeg2, "V_MPEG2"),
        (Codec::Mpeg1, "V_MPEG1"),
        (Codec::Av1, "V_AV1"),
        (Codec::Ac3, "A_AC3"),
        (Codec::Ac3Plus, "A_EAC3"),
        (Codec::TrueHd, "A_TRUEHD"),
        (Codec::Dts, "A_DTS"),
        (Codec::DtsHdHr, "A_DTS"),
        (Codec::DtsHdMa, "A_DTS"),
        (Codec::Lpcm, "A_PCM/INT/BIG"),
        (Codec::Aac, "A_AAC"),
        (Codec::Mp2, "A_MPEG/L2"),
        (Codec::Mp3, "A_MPEG/L3"),
        (Codec::Flac, "A_FLAC"),
        (Codec::Opus, "A_OPUS"),
    ] {
        let track = if want.starts_with('V') {
            MkvTrack::video(&video_stream(0xE0, codec))
        } else {
            MkvTrack::audio(&audio_stream(codec))
        };
        assert_eq!(track.codec_id, want, "{codec:?}");
    }
}

// Version 1.0, then profile (7 bits), level (6), RPU, EL and BL present, compatibility id (4).
#[test]
fn a_dolby_vision_config_packs_its_fields() {
    for (level, compat_id, want) in [
        (6, 0, [1, 0, 0x0E, 0x37, 0x00]),
        (6, 1, [1, 0, 0x0E, 0x37, 0x10]),
        (0x20, 0, [1, 0, 0x0F, 0x07, 0x00]),
    ] {
        let config = dolby_vision_config(7, level, true, compat_id);
        assert_eq!(config[..5], want, "level {level}, id {compat_id}");
        assert_eq!(config[5..], [0; 19], "reserved");
    }
}

// FlagDefault is 1 when absent. A PGS track always has a FlagForced, which `finish()` may
// correct; another track only when forced.
#[test]
fn default_and_forced_flags_are_written_where_they_say_something() {
    let sub = |codec, forced| {
        MkvTrack::subtitle(&SubtitleStream {
            forced,
            ..parts::subtitle_stream(0x20, codec)
        })
    };
    let second_audio = MkvTrack {
        is_default: false,
        ..make_audio_track()
    };
    let data = header_of(&[
        make_video_track(),
        make_audio_track(),
        second_audio,
        sub(Codec::Pgs, true),
        sub(Codec::Pgs, false),
        sub(Codec::DvdSub, true),
        sub(Codec::DvdSub, false),
    ]);
    let flags = |id| -> Vec<Option<u64>> {
        let entries = track_entries(&data).into_iter();
        entries.map(|t| child_uint(&data, t, id)).collect()
    };
    let no = Some(0);
    assert_eq!(flags(ebml::FLAG_DEFAULT), [None, None, no, no, no, no, no]);
    assert_eq!(
        flags(ebml::FLAG_FORCED),
        [None, None, None, Some(1), no, Some(1), None]
    );
}

// An HD DVD names no language: the Language element must not be empty.
#[test]
fn a_stream_without_a_language_is_written_as_und() {
    let audio = AudioStream {
        language: Default::default(),
        ..audio_stream(Codec::Ac3Plus)
    };
    let subtitle = SubtitleStream {
        language: Default::default(),
        ..parts::subtitle_stream(0x1200, Codec::Pgs)
    };
    let data = header_of(&[MkvTrack::audio(&audio), MkvTrack::subtitle(&subtitle)]);
    for entry in track_entries(&data) {
        let (at, len) = find_child(&data, entry, ebml::LANGUAGE).unwrap();
        assert_eq!(&data[at..at + len], b"und");
    }
}

#[test]
fn the_probe_reads_what_the_writer_declares() {
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames_for(10.0, 1.0));
    let p = crate::stream::probe_mkv(Cursor::new(&data)).unwrap();
    assert_eq!(p.muxing_app.as_deref(), Some(OWN_APP));
    assert_eq!(p.writing_app.as_deref(), Some(OWN_APP));
    assert_eq!(p.timestamp_scale, TIMESTAMP_SCALE_NS as u64);
    assert!((p.duration_secs.unwrap() - 10.0).abs() < 0.1, "{p:?}");
    let ids: Vec<&str> = p.tracks.iter().map(|t| t.codec_id.as_str()).collect();
    assert_eq!(ids, [ebml::CODEC_H264, ebml::CODEC_AC3]);
    assert_eq!(p.tracks[1].language, "eng");
    assert_eq!(p.last_cue_secs, None);

    let p = crate::stream::probe_mkv_with_cues(Cursor::new(&data)).unwrap();
    let cue = p.last_cue_secs.expect("writer emits Cues");
    assert!((8.0..=10.0).contains(&cue), "last cue {cue}");
}

// The second name needs a 2-byte size.
#[test]
fn a_writing_program_of_any_length_moves_nothing() {
    let long = format!("freemkv 123.456.789 (g{})", "a".repeat(128));
    for app in ["freemkv 1.8.9", long.as_str()] {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let writer = SharedWriter(shared.clone());
        let tracks = [make_video_track()];
        let mut muxer = MkvMuxer::new_with_app(writer, &tracks, &[], None, 0.0, &[], app).unwrap();
        let frames = [
            (0, true, vec![0xAB; 64]),
            (1_000_000_000, false, vec![0xCD; 32]),
        ];
        for (pts, key, data) in &frames {
            muxer.write_frame(0, *pts, *key, data, None, None).unwrap();
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        let probe = crate::stream::probe_mkv_with_cues(Cursor::new(&data)).unwrap();
        assert_eq!(probe.muxing_app.as_deref(), Some(app));
        assert_eq!(probe.writing_app.as_deref(), Some(app));
        assert_eq!(probe.last_cue_secs, Some(0.0));
        check_seekhead(&data, &[ebml::INFO, ebml::TRACKS, ebml::CUES, ebml::TAGS]);
        let got: Vec<_> = (read_back(data).into_iter())
            .map(|f| (f.pts, f.keyframe, f.data))
            .collect();
        assert_eq!(got, frames);
    }
}

#[test]
fn chapters_are_written_in_one_edition() {
    let chapters = [0.0, 300.0, 600.0].map(|time_secs| Chapter {
        time_secs,
        name: "Chapter".into(),
    });
    let data = finished_file(&[make_video_track()], 900.0, &chapters, |m| {
        m.write_frame(0, 0, true, &[1], None, None).unwrap();
    });
    let (start, size) = segment_child(&data, ebml::CHAPTERS);
    let editions = master_children(&data, start, size);
    assert_eq!(editions.len(), 1);
    let (id, at, len) = editions[0];
    assert_eq!(id, ebml::EDITION_ENTRY);
    let times: Vec<_> = (master_children(&data, at, len as usize).into_iter())
        .filter(|c| c.0 == ebml::CHAPTER_ATOM)
        .map(|(_, at, len)| child_uint(&data, (at, len as usize), ebml::CHAPTER_TIME_START))
        .collect();
    assert_eq!(times, [0u64, 300_000_000_000, 600_000_000_000].map(Some));
}

// ── Values corrected at the end ──

// The header has the scan type of the first picture, here a progressive leader.
#[test]
fn the_scan_majority_corrects_the_flag_and_fills_the_reserved_field_order() {
    use packetizer::codec::FieldOrder::{Bff, Progressive, Tff};
    for (codec_id, scan, want) in [
        // Only MPEG-2 has room reserved for a FieldOrder.
        (ebml::CODEC_H264, Tff, None),
        (ebml::CODEC_MPEG2, Tff, Some(ebml::FIELD_ORDER_TFF)),
        (ebml::CODEC_MPEG2, Bff, Some(ebml::FIELD_ORDER_BFF)),
    ] {
        let track = MkvTrack {
            codec_id,
            ..make_video_track()
        };
        let data = finished_file(&[track], 0.0, &[], |m| {
            for (i, scan) in (0i64..).zip([Progressive, scan, scan, scan]) {
                let pts = i * 40_000_000;
                m.write_frame_at(0, pts, i == 0, &[1, 2], None, None, None, Some(scan))
                    .unwrap();
            }
        });
        let video = find_child(&data, first_track_entry(&data), ebml::VIDEO).unwrap();
        let uint = |id| child_uint(&data, video, id);
        let interlaced = Some(ebml::INTERLACED_INTERLACED);
        assert_eq!(
            uint(ebml::FLAG_INTERLACED),
            interlaced,
            "{codec_id} {scan:?}"
        );
        assert_eq!(uint(ebml::FIELD_ORDER), want.map(u64::from), "{codec_id}");
    }
}

// Film on NTSC: frames last 3 and 2 fields in turn, 23.976 a second where 29.97 is declared.
#[test]
fn mpeg2_default_duration_follows_the_measured_frame_period() {
    const FIELD_NS: i64 = 1_001_000_000_000 / 60_000;
    for (first_fields, want) in [(3, 41_708_333), (2, 33_366_666)] {
        let track = MkvTrack {
            codec_id: ebml::CODEC_MPEG2,
            codec_private: None,
            default_duration_ns: 33_366_666,
            ..make_video_track()
        };
        let data = finished_file(&[track], 0.0, &[], |m| {
            for i in 0..240i64 {
                let pts = FIELD_NS * (i / 2 * (first_fields + 2) + i % 2 * first_fields);
                m.write_frame(0, pts, i % 12 == 0, &[1, 2], None, None)
                    .unwrap();
            }
        });
        let got = child_uint(&data, first_track_entry(&data), ebml::DEFAULT_DURATION);
        assert_eq!(got, Some(want), "{first_fields} fields");
    }
}

#[test]
fn flag_forced_follows_the_display_sets() {
    // The FlagForced of PGS tracks, each given as its disc label and its sets' forced flags.
    let flags = |subs: &[(bool, &[bool])]| -> Vec<Option<u64>> {
        let mut tracks = vec![make_video_track()];
        tracks.extend(subs.iter().map(|s| pgs_subtitle_track(0x1200, s.0)));
        let data = finished_file(&tracks, 60.0, &[], |m| {
            m.write_frame(0, 0, true, &[0; 16], Some(40_000_000), None)
                .unwrap();
            for (track, (_, sets)) in (1..).zip(subs) {
                for (ms, &forced) in (1..).zip(*sets) {
                    // A presentation composition segment of one object.
                    let mut pcs = [0u8; 18];
                    pcs[0] = 0x16;
                    pcs[13] = 1;
                    pcs[17] = if forced { 0x40 } else { 0 };
                    m.write_frame(track, ms * 1_000_000, true, &pcs, Some(2_000_000), None)
                        .unwrap();
                }
            }
        });
        let entries = track_entries(&data).into_iter().skip(1);
        entries
            .map(|t| child_uint(&data, t, ebml::FLAG_FORCED))
            .collect()
    };
    // The second track shows that this disc uses the flag: the first one's label is wrong.
    let wrong = flags(&[(true, &[false; 12]), (false, &[true; 3])]);
    assert_eq!(wrong, [Some(0), Some(1)]);
    // No set of the disc has the flag: the labels stand.
    let unused = flags(&[(true, &[false; 12]), (false, &[false; 12])]);
    assert_eq!(unused, [Some(1), Some(0)]);
    assert_eq!(flags(&[(false, &[true])]), [Some(1)]);
    assert_eq!(flags(&[(false, &[true, false])]), [Some(0)]);
}

// Cues without a cue point and Tags without a duration are not written.
#[test]
fn the_seekhead_names_only_what_is_written() {
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames_for(10.0, 1.0));
    check_seekhead(&data, &[ebml::INFO, ebml::TRACKS, ebml::CUES, ebml::TAGS]);

    let no_cues = finished_file(&tracks, 60.0, &[], |m| {
        m.write_frame(0, 0, true, &[1, 2, 3], None, None).unwrap();
        m.cues.clear();
    });
    check_seekhead(&no_cues, &[ebml::INFO, ebml::TRACKS, ebml::TAGS]);

    let (no_duration, _) = mux_to_bytes(&tracks, &[], &[(0, 0, true, vec![0xAA; 16])]);
    check_seekhead(&no_duration, &[ebml::INFO, ebml::TRACKS, ebml::CUES]);
    assert_eq!(read_back(no_duration)[0].data, [0xAA; 16]);
}

#[test]
fn the_duration_is_the_declared_one_else_the_measured_one() {
    let duration = |declared, frames: &[(usize, i64, bool, Vec<u8>)]| {
        let tracks = [make_video_track(), make_audio_track()];
        let data = finished_file(&tracks, declared, &[], |m| {
            for (track, pts, key, data) in frames {
                m.write_frame(*track, *pts, *key, data, None, None).unwrap();
            }
        });
        find_duration_ticks(&data)
    };
    let five_secs = frames_for(5.0, 1.0);
    assert_eq!(duration(100.0, &five_secs), Some(1_000_000.0));
    // The start of the last frame, 120 / 24 s less the rounding.
    assert_eq!(duration(0.0, &five_secs), Some(49_999.0));
    // No time passed: no element, as players read 0.0 as an empty file.
    assert_eq!(duration(0.0, &[(0, 0, true, vec![0xAA; 16])]), None);
}

// ── Timestamps ──

#[test]
fn block_times_rise_except_on_video_stamped_with_pts() {
    let written = |reordered, times: &[i64]| -> Vec<i64> {
        let mut prev = None;
        let next = times.iter().map(|&t| {
            prev = Some(block_ts(reordered, prev, t));
            prev.unwrap()
        });
        next.collect()
    };
    assert_eq!(
        written(false, &[1000, 1000, 1000, 999, 1032, 1032, 1064]),
        [1000, 1001, 1002, 1003, 1032, 1033, 1064]
    );
    assert_eq!(monotonic_ts(Some(i64::MAX), i64::MAX), i64::MAX);
    // B-frames step back in decode order.
    let gop = [1000, 1000, 960, 920, 1080, 1040];
    assert_eq!(written(true, &gop), gop);
}

// Video is tracks 0 and 1, sound track 2; all times are ticks of 0.1 ms.
#[test]
fn blocks_state_their_time_relative_to_their_cluster() {
    let check = |what: &str, frames: &[(usize, i64, bool)], want: &[(i64, i16)]| {
        let tracks = [make_video_track(), make_video_track(), make_audio_track()];
        let frames: Vec<_> = (frames.iter())
            .map(|&(track, ticks, key)| (track, ticks * TIMESTAMP_SCALE_NS, key, vec![0x65, 1]))
            .collect();
        let (data, _) = mux_to_bytes(&tracks, &[], &frames);
        let got: Vec<_> = (all_block_timestamps(&data).iter())
            .map(|&(cluster, rel, _)| (cluster, rel))
            .collect();
        assert_eq!(got, want, "{what}");
        check_cues(&data);
    };
    check(
        "a second video track, as a Dolby Vision layer, keeps its PTS",
        &[(0, 0, true), (1, 0, true), (1, 800, false), (1, 400, false)],
        &[(0, 0), (0, 0), (0, 800), (0, 400)],
    );
    check(
        "equal sound times are written rising",
        &[(0, 0, true), (2, 0, false), (2, 0, false), (2, 0, false)],
        &[(0, 0), (0, 0), (0, 1), (0, 2)],
    );
    check(
        "the first keyframe is time 0",
        &[(0, 100_000, true), (0, 100_400, false)],
        &[(0, 0), (0, 400)],
    );
    check(
        "sound from before it is written at 0",
        &[(0, 100_000, true), (2, 50_000, true)],
        &[(0, 0), (0, 0)],
    );
    check(
        "sound out of reach of the open cluster gets its own",
        &[(0, 0, true), (0, 400_000, true), (2, 0, true)],
        &[(0, 0), (400_000, 0), (0, 0)],
    );
    check(
        "within a cluster",
        &[(0, 0, true), (0, 10_000, false)],
        &[(0, 0), (0, 10_000)],
    );
    // Video that steps back 3 s or more opens an epoch, so i16::MIN is out of its reach.
    check(
        "B-frames from before the cluster's keyframe, and the last time in reach",
        &[
            (0, 0, true),
            (0, 40_000, true),
            (0, 36_000, false),
            (0, 11_000, false),
            (0, 40_000 + MAX_BLOCK_REL, false),
        ],
        &[
            (0, 0),
            (40_000, 0),
            (40_000, -4_000),
            (40_000, -29_000),
            (40_000, i16::MAX),
        ],
    );
    check(
        "a keyframe after 2 s opens a cluster",
        &[(0, 0, true), (0, 20_000, true)],
        &[(0, 0), (20_000, 0)],
    );
    check(
        "one just before does not",
        &[(0, 0, true), (0, 19_990, true)],
        &[(0, 0), (0, 19_990)],
    );
}

// The video goes back to 0 at a clip boundary while the other track still delivers the end of
// the first clip: that straggler must not open an epoch of its own and stretch the timeline.
#[test]
fn a_straggler_after_a_clip_boundary_does_not_stretch_the_timeline() {
    for (case, tracks, video, other) in [
        ("sound", [make_video_track(), make_audio_track()], 0, 1),
        (
            "sound first",
            [make_audio_track(), make_video_track()],
            1,
            0,
        ),
        (
            "second video",
            [make_video_track(), make_video_track()],
            0,
            1,
        ),
    ] {
        let frames = [
            (video, 0),
            (other, 0),
            (video, 600_000),
            (other, 600_000),
            (video, 0),
            (other, 599_500),
            (other, 0),
            (video, 5_000),
        ]
        .map(|(track, ms)| (track, ms * 1_000_000, true, vec![1; 16]));
        let (data, count) = mux_to_bytes(&tracks, &[], &frames);
        assert_eq!(count, 8, "{case}: every frame is written");
        let times: Vec<u64> = find_clusters(&data).iter().map(|c| c.2).collect();
        assert!(times.is_sorted(), "{case}: {times:?}");
        // Both clips last 605 s.
        let last = times[times.len() - 1];
        assert!((6_000_000..6_060_000).contains(&last), "{case}: {times:?}");
    }
}

// ── Clusters and cues ──

// SimpleBlocks, and BlockGroups as DVD video has them.
#[test]
fn every_cluster_opens_on_a_video_keyframe_and_has_a_cue() {
    for duration in [None, Some(33_366_667)] {
        let frames: Vec<DurFrame> = (frames_for(30.0, 1.0).into_iter())
            .map(|(track, pts, key, data)| (track, pts, key, data, duration))
            .collect();
        let data = mux_with_durations(&[make_video_track(), make_audio_track()], &frames);
        assert_eq!(check_cues(&data), [1; 15], "30 s, a cluster every 2 s");
        let blocks = all_blocks(&data);
        for cluster in blocks.chunk_by(|a, b| a.cluster_ts == b.cluster_ts) {
            let first = &cluster[0];
            assert_eq!(first.grouped, duration.is_some());
            assert_eq!((first.track, first.reference), (1, None));
            assert!(first.grouped || first.flags == 0x80);
        }
    }
}

// Sound alone for a minute after the only keyframe: a block reaches 3.2767 s from its cluster.
#[test]
fn a_long_stretch_without_a_keyframe_is_split_into_cued_clusters() {
    let sound: Vec<i64> = (0..=600).map(|i| i * 1000).collect();
    let mut frames = vec![(0, 0, true, vec![0xAB; 16])];
    frames.extend(
        sound
            .iter()
            .map(|t| (1, t * TIMESTAMP_SCALE_NS, true, vec![0xCD; 16])),
    );
    let (data, _) = mux_to_bytes(&[make_video_track(), make_audio_track()], &[], &frames);
    let blocks = all_block_timestamps(&data);
    let times: Vec<i64> = blocks[1..].iter().map(|b| b.2).collect();
    assert_eq!(times, sound);
    let clusters: Vec<u64> = find_clusters(&data).iter().map(|c| c.2).collect();
    let want: Vec<u64> = (0..=600_000).step_by(33_000).collect();
    assert_eq!(clusters, want);
    let tracks = check_cues(&data);
    assert_eq!(tracks[0], 1);
    assert!(tracks[1..].iter().all(|&t| t == 2), "{tracks:?}");
}

#[test]
fn frames_before_the_first_keyframe_are_dropped_counted_and_said() {
    let (data, events) = crate::testlog::capture(|| {
        finished_file(&[make_video_track()], 60.0, &[], |m| {
            for pts in [0, 1_000_000] {
                m.write_frame(0, pts, false, &[1; 8], None, None).unwrap();
            }
            assert_eq!((m.dropped_pre_cluster, m.frame_count), (2, 0));
            m.write_frame(0, 41_000_000, true, &[3; 8], None, None)
                .unwrap();
            assert_eq!((m.dropped_pre_cluster, m.frame_count), (2, 1));
        })
    });
    assert_eq!(warnings_saying(&events, "before the first cluster"), 1);
    let blocks = all_blocks(&data);
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].data, [3; 8]);
}

// ── Titles that yield no file ──

// `Error::Empty` marks a stub that a rip of all titles skips.
#[test]
fn a_title_without_output_is_empty_and_its_dropped_frames_are_said() {
    let check = |frames: &[(usize, i64, bool)], said: usize| {
        let tracks = [make_video_track(), make_audio_track()];
        let mut m = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
        for &(track, pts, key) in frames {
            m.write_frame(track, pts, key, &[0xAA; 8], None, None)
                .unwrap();
        }
        let (result, events) = crate::testlog::capture(|| m.finish());
        let held = crate::error::held(&result.unwrap_err());
        assert_eq!(held, Some(crate::Error::Empty));
        let warned = events.iter().filter(|e| {
            e.level == tracing::Level::WARN
                && e.message().contains("every frame of the title was dropped")
        });
        assert_eq!(warned.count(), said);
    };
    check(&[], 0);
    // Beside video, a keyframe of the sound opens nothing.
    check(
        &[(1, 0, true), (0, 10_000_000, false), (1, 20_000_000, true)],
        1,
    );
}

fn is_most_dropped(e: &io::Error) -> bool {
    let inner = e.get_ref().and_then(|e| e.downcast_ref());
    matches!(inner, Some(packetizer::Error::MostDropped { .. }))
}

#[test]
fn a_seam_plan_that_drops_most_frames_fails_the_mux() {
    let clips = [
        parts::clip("00000", 100 * 45_000, 200 * 45_000),
        parts::clip("00001", 200 * 45_000, 300 * 45_000),
    ];
    // Two frames before the first IN mark, which are dropped, then those at `kept` seconds.
    let run = |kept: &[i64]| {
        let tracks = [make_video_track()];
        let mut m = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 100.0, &[]).unwrap();
        m.set_clips(&clips);
        for secs in [0, 1].iter().chain(kept) {
            m.write_frame(0, secs * 1_000_000_000, true, &[1; 16], None, None)
                .unwrap();
        }
        m.finish()
    };
    run(&[150, 151]).expect("2 dropped, 2 written");
    let e = run(&[150]).unwrap_err();
    assert!(is_most_dropped(&e), "{e}");
    // Not `Error::Empty`: a rip of all titles would skip a real feature without a word.
    let e = run(&[]).unwrap_err();
    assert_eq!(
        e.get_ref().and_then(|e| e.downcast_ref()),
        Some(&packetizer::Error::NothingWritten)
    );
}

// ── Blocks ──

#[test]
fn a_track_number_takes_one_two_or_three_bytes() {
    let check = |number, want: &[u8]| {
        let (bytes, len) = track_vint(number);
        assert_eq!(&bytes[..len], want, "{number:#x}");
    };
    check(1, &[0x81]);
    check(0x7F, &[0xFF]);
    check(0x80, &[0x40, 0x80]);
    check(0x3FFF, &[0x7F, 0xFF]);
    check(0x4000, &[0x20, 0x40, 0x00]);
    check(0x1F_FFFF, &[0x3F, 0xFF, 0xFF]);
}

// The keyframe flag (0x80) is reserved in a BlockGroup. A duration is at least one tick: 0
// would take a subtitle off the screen at once.
#[test]
fn a_block_states_its_track_flags_duration_and_bytes() {
    let ms = |ms: i64| ms * 1_000_000;
    let data = mux_with_durations(
        &[make_video_track(), make_audio_track()],
        &[
            (0, 0, true, vec![0x11, 0x22, 0x33, 0x44, 0x55], None),
            (1, 0, false, vec![0x0B, 0x77, 0x00], None),
            (0, ms(40), true, vec![0xCC, 0xDD], Some(40_000_000)),
            (1, ms(32), false, vec![0x0B, 0x77, 0x01], None),
            (0, ms(50), true, vec![0xBB], Some(50_000)),
            (0, ms(60), false, vec![0xEE], None),
        ],
    );
    let got: Vec<_> = (all_blocks(&data).into_iter())
        .map(|b| (b.grouped, b.track, b.flags, b.duration, b.data))
        .collect();
    assert_eq!(
        got,
        [
            (false, 1, 0x80, 0, vec![0x11, 0x22, 0x33, 0x44, 0x55]),
            (false, 2, 0, 0, vec![0x0B, 0x77, 0x00]),
            (true, 1, 0, 400, vec![0xCC, 0xDD]),
            (false, 2, 0, 0, vec![0x0B, 0x77, 0x01]),
            (true, 1, 0, 1, vec![0xBB]),
            (false, 1, 0, 0, vec![0xEE]),
        ]
    );
}

// An MPEG-2 picture has a duration, so it is a BlockGroup, where only a ReferenceBlock tells
// that it is no keyframe. The sizes need 2 and 3 bytes.
#[test]
fn frames_read_back_with_their_track_keyframe_flag_and_bytes() {
    let video = VideoStream {
        resolution: Resolution::R480i,
        frame_rate: titles::FrameRate::F29_97,
        color_space: ColorSpace::Bt470bg,
        ..video_stream(0xE0, Codec::Mpeg2)
    };
    let tracks = [MkvTrack::video(&video), make_audio_track()];
    let want = [
        (0, true, vec![0xAA; 188_459]),
        (1, false, vec![0x0B, 0x77, 0x00]),
        (0, false, vec![0xBB; 27_053]),
        (0, false, vec![0xCC; 4_096]),
    ];
    for duration in [None, Some(33_366_667)] {
        let frames: Vec<DurFrame> = (want.iter().zip([0, 0, 33_366_667, 66_733_334]))
            .map(|((track, key, data), pts)| (*track, pts, *key, data.clone(), duration))
            .collect();
        let data = mux_with_durations(&tracks, &frames);
        if duration.is_some() {
            let references: Vec<_> = (all_block_groups(&data).iter())
                .map(|g| (g.track, g.reference))
                .collect();
            // Video names its keyframe at tick 0, sound says "not known" (0).
            let want = [(1, None), (2, Some(0)), (1, Some(-333)), (1, Some(-667))];
            assert_eq!(references, want);
        }
        let got: Vec<_> = (read_back(data).into_iter())
            .map(|f| (f.track, f.keyframe, f.data))
            .collect();
        assert!(got == want, "duration {duration:?}");
    }
}

// ── Subtitle durations ──

// A subtitle in a SimpleBlock has no end, as its track has no DefaultDuration. A PGS set
// without one ends at the next set on its own track, or after 30 s.
#[test]
fn every_pgs_block_states_a_duration() {
    let set = |n| vec![0x16, n];
    let groups = |data: &[u8]| -> Vec<(u64, u64)> {
        let groups = all_block_groups(data).into_iter();
        groups.map(|g| (g.track, g.duration)).collect()
    };
    let data = mux_with_durations(
        &[
            make_video_track(),
            make_subtitle_track(),
            make_subtitle_track(),
        ],
        &[
            (0, 0, true, vec![0xAA], None),
            (1, 100_000_000, true, set(1), None),
            (2, 200_000_000, true, set(2), None),
            (0, 1_000_000_000, false, vec![0xBB], None),
            (1, 2_100_000_000, true, set(3), Some(0)),
            (1, 2_500_000_000, true, set(4), None),
            (0, 40_000_000_000, true, vec![0xCC], None),
            (1, 40_100_000_000, true, set(5), Some(0)),
        ],
    );
    assert_eq!(
        groups(&data),
        [(2, 20_000), (3, 300_000), (2, 1), (2, 300_000), (2, 1)],
        "the fourth has its next set 37 s later"
    );
    assert_eq!(all_simple_block_tracks(&data), [1, 1, 1]);

    let without_video = mux_with_durations(
        &[make_subtitle_track(), make_subtitle_track()],
        &[
            (0, 0, true, set(1), Some(2_000_000_000)),
            (0, 1_000_000_000, true, set(2), None),
            (0, 2_000_000_000, true, set(3), None),
            (1, 500_000_000, true, set(4), None),
        ],
    );
    assert_eq!(
        groups(&without_video),
        [(1, 20_000), (1, 10_000), (1, 300_000), (2, 300_000)]
    );
    assert!(all_simple_block_tracks(&without_video).is_empty());
}

// A duration past 2^63 ns is damaged: it ends as one that is not known does.
#[test]
fn a_duration_out_of_range_is_not_known() {
    let set = vec![0x16, 1];
    let damaged = [
        (0, 0, true, set.clone(), Some(u64::MAX)),
        (0, 2_000_000_000, true, set, Some(1 << 63)),
    ];
    let data = mux_with_durations(&[make_subtitle_track()], &damaged);
    let durations: Vec<u64> = (all_block_groups(&data).iter())
        .map(|g| g.duration)
        .collect();
    assert_eq!(durations, [20_000, 300_000]);
}

// An SPU: its size, the offset of its first command sequence (6), 2 bytes of pixels, then the
// sequences, each its delay, the offset of the next one (the last: its own) and its commands.
#[test]
fn a_vobsub_block_ends_at_its_stop_command() {
    let durations = |frames: &[DurFrame]| -> Vec<u64> {
        let track = MkvTrack {
            codec_id: ebml::CODEC_VOBSUB,
            ..make_subtitle_track()
        };
        let data = mux_with_durations(&[track], frames);
        all_block_groups(&data).iter().map(|g| g.duration).collect()
    };
    // The delay 0x0100 is 256 * 1024 / 90_000 s. The stop (0x02) is in the second sequence.
    let chained = vec![
        0, 18, 0, 6, 0xAB, 0xCD, 0, 0, 0, 12, 0x01, 0xFF, 0x01, 0x00, 0, 12, 0x02, 0xFF,
    ];
    assert_eq!(durations(&[(0, 0, true, chained, None)]), [29_127]);

    // It follows one command of each other kind, with their arguments.
    let mut after_others = vec![0, 31, 0, 6, 0xAB, 0xCD, 0x01, 0x00, 0, 6, 0x01];
    after_others.extend([0x03, 0x11, 0x22, 0x04, 0x33, 0x44]);
    after_others.extend([0x05, 1, 2, 3, 4, 5, 6, 0x06, 1, 2, 3, 4, 0x02, 0xFF]);
    assert_eq!(durations(&[(0, 0, true, after_others, None)]), [29_127]);

    // Without one the next SPU ends it, or 10 s.
    let endless = vec![0, 12, 0, 6, 0xAB, 0xCD, 0, 0, 0, 6, 0x01, 0xFF];
    let twice = [
        (0, 0, true, endless.clone(), None),
        (0, 2_000_000_000, true, endless, None),
    ];
    assert_eq!(durations(&twice), [20_000, 100_000]);
}

fn memory_muxer(tracks: &[MkvTrack]) -> MkvMuxer<Cursor<Vec<u8>>> {
    MkvMuxer::new(Cursor::new(Vec::new()), tracks, None, 0.0, &[]).unwrap()
}

// The file that `write` muxes over `tracks`, or the error of `finish`.
fn finish_written(
    tracks: &[MkvTrack],
    write: impl FnOnce(&mut MkvMuxer<&mut Cursor<Vec<u8>>>),
) -> io::Result<Vec<u8>> {
    let mut out = Cursor::new(Vec::new());
    let mut muxer = MkvMuxer::new(&mut out, tracks, None, 0.0, &[])?;
    write(&mut muxer);
    muxer.finish()?;
    Ok(out.into_inner())
}

// The body (start, size) that the child IDs of `path` lead to from the master body `at`.
fn descend(data: &[u8], mut at: (usize, usize), path: &[u32]) -> Option<(usize, usize)> {
    for &id in path {
        let children = master_children(data, at.0, at.1);
        let (_, start, size) = children.into_iter().find(|c| c.0 == id)?;
        at = (start, size as usize);
    }
    Some(at)
}

// The body that `path` leads to from the first TrackEntry.
fn track_path_body<'a>(data: &'a [u8], path: &[u32]) -> Option<&'a [u8]> {
    let (start, size) = descend(data, first_track_entry(data), path)?;
    Some(&data[start..start + size])
}

fn track_path_uint(data: &[u8], path: &[u32]) -> Option<u64> {
    let body = track_path_body(data, path)?;
    Some(body.iter().fold(0, |v, &b| (v << 8) | u64::from(b)))
}

fn track_entry_child_body(data: &[u8], id: u32) -> Option<&[u8]> {
    track_path_body(data, &[id])
}

// The time of every SimpleBlock, in ticks.
fn block_ticks(data: &[u8]) -> Vec<i64> {
    all_block_timestamps(data).iter().map(|b| b.2).collect()
}

fn warnings_saying(events: &[crate::testlog::CapturedEvent], text: &str) -> usize {
    let said = |e: &&crate::testlog::CapturedEvent| {
        e.level == tracing::Level::WARN && e.message().contains(text)
    };
    events.iter().filter(said).count()
}

#[track_caller]
fn assert_rising(times: &[i64]) {
    assert!(times.windows(2).all(|w| w[0] < w[1]), "{times:?}");
}

// A late AAC CodecPrivate fills the reserve exactly, whatever its length, up to 125 bytes.
#[test]
fn late_aac_codec_private_fills_the_reserve_exactly() {
    for len in [2usize, 13, 14, 40, 123, 124, 125, 126] {
        let fits = len <= 125;
        let mut muxer = memory_muxer(&[MkvTrack {
            codec_id: ebml::CODEC_AAC,
            ..make_audio_track()
        }]);
        let private: Vec<u8> = (1..=len as u8).collect();
        let filled = muxer.set_codec_private(0, &private).unwrap();
        assert_eq!(filled, fits, "len {len}");
        let data = muxer.writer.into_inner();
        let written = track_entry_child_body(&data, ebml::CODEC_PRIVATE);
        assert_eq!(written, fits.then_some(&private[..]), "len {len}");
        let (start, size) = first_track_entry(&data);
        let children = master_children(&data, start, size);
        let end = children.iter().map(|&(_, at, n)| at + n as usize).max();
        assert_eq!(
            end,
            Some(start + size),
            "len {len}: children fill the entry"
        );
        assert!(track_entry_child_body(&data, ebml::AUDIO).is_some());
    }
}

// No player can set up a decoder for it.
#[test]
fn an_aac_track_left_without_its_codec_private_is_said() {
    let aac = || MkvTrack {
        codec_id: ebml::CODEC_AAC,
        ..make_audio_track()
    };
    for (private, frames, said) in [(None, 1, 1), (Some([0x11, 0x90]), 1, 0), (None, 0, 0)] {
        let (_, events) = crate::testlog::capture(|| {
            finished_file(&[make_video_track(), aac()], 1.0, &[], |m| {
                m.write_frame(0, 0, true, &[1; 8], None, None).unwrap();
                for _ in 0..frames {
                    m.write_frame(1, 0, true, &[1; 8], None, None).unwrap();
                }
                if let Some(private) = private {
                    assert!(m.set_codec_private(1, &private).unwrap());
                }
            })
        });
        assert_eq!(warnings_saying(&events, "holds no CodecPrivate"), said);
    }
}

// Colour needs a matrix or a transfer; HDR10 metadata that was not measured is never made up.
#[test]
fn colour_is_written_when_signalled_and_without_invented_hdr10() {
    for (matrix, transfer, written) in [
        (0, 0, false),
        (1, 1, true),
        (9, 16, true),
        (9, 0, true),
        (0, 16, true),
    ] {
        let data = header_of(&[MkvTrack {
            colour_matrix: matrix,
            colour_transfer: transfer,
            ..make_video_track()
        }]);
        let colour = track_path_body(&data, &[ebml::VIDEO, ebml::COLOUR]);
        assert_eq!(colour.is_some(), written, "{matrix}/{transfer}");
        for id in [ebml::MASTERING_METADATA, ebml::MAX_CLL, ebml::MAX_FALL] {
            assert_eq!(find_id(&data, id), None, "{id:#x}");
        }
    }
}

// SEI units become Matroska's: chromaticity x 0.00002, luminance x 0.0001 cd/m2, light levels
// as they are. The SEI lists the primaries as G, B, R.
#[test]
fn hdr10_metadata_is_written_in_matroska_units() {
    let full = packetizer::codec::Hdr10Metadata {
        display_primaries_x: [8500, 6550, 35400],
        display_primaries_y: [39850, 2300, 14600],
        white_point_x: 15635,
        white_point_y: 16450,
        max_display_mastering_luminance: 10_000_000,
        min_display_mastering_luminance: 1,
        max_content_light_level: Some(1000),
        max_pic_average_light_level: Some(400),
    };
    let header = |hdr10| {
        header_of(&[MkvTrack {
            colour_matrix: 9,
            colour_transfer: 16,
            colour_primaries: 9,
            colour_range: 1,
            hdr10: Some(hdr10),
            ..make_video_track()
        }])
    };
    let light = |data: &[u8]| {
        [ebml::MAX_CLL, ebml::MAX_FALL]
            .map(|id| track_path_uint(data, &[ebml::VIDEO, ebml::COLOUR, id]))
    };
    let data = header(full);
    for (id, want) in [
        (ebml::PRIMARY_R_CHROMATICITY_X, 35400.0 * 0.00002),
        (ebml::PRIMARY_R_CHROMATICITY_Y, 14600.0 * 0.00002),
        (ebml::PRIMARY_G_CHROMATICITY_X, 8500.0 * 0.00002),
        (ebml::PRIMARY_G_CHROMATICITY_Y, 39850.0 * 0.00002),
        (ebml::PRIMARY_B_CHROMATICITY_X, 6550.0 * 0.00002),
        (ebml::PRIMARY_B_CHROMATICITY_Y, 2300.0 * 0.00002),
        (ebml::WHITE_POINT_CHROMATICITY_X, 15635.0 * 0.00002),
        (ebml::WHITE_POINT_CHROMATICITY_Y, 16450.0 * 0.00002),
        (ebml::LUMINANCE_MAX, 1000.0),
        (ebml::LUMINANCE_MIN, 0.0001),
    ] {
        let path = [ebml::VIDEO, ebml::COLOUR, ebml::MASTERING_METADATA, id];
        let body = track_path_body(&data, &path).expect("mastering value");
        let got = f64::from_be_bytes(body.try_into().unwrap());
        assert_eq!(got, want, "{id:#x}");
    }
    assert_eq!(light(&data), [Some(1000), Some(400)]);

    let data = header(packetizer::codec::Hdr10Metadata {
        max_content_light_level: None,
        max_pic_average_light_level: None,
        ..full
    });
    assert!(find_id(&data, ebml::LUMINANCE_MAX).is_some());
    assert_eq!(light(&data), [None, None], "left out, not zero");
}

#[test]
fn the_scan_type_is_written_in_the_video_element() {
    for (interlaced, field_order, flag, order) in [
        (true, ebml::FIELD_ORDER_TFF, 1, Some(1)),
        (false, ebml::FIELD_ORDER_UNDETERMINED, 2, None),
    ] {
        let data = header_of(&[MkvTrack {
            interlaced,
            field_order,
            ..make_video_track()
        }]);
        let uint = |path: &[u32]| track_path_uint(&data, path);
        assert_eq!(uint(&[ebml::VIDEO, ebml::FLAG_INTERLACED]), Some(flag));
        assert_eq!(uint(&[ebml::VIDEO, ebml::FIELD_ORDER]), order);
        assert_eq!(uint(&[ebml::DEFAULT_DURATION]), Some(41_708_333));
        assert_eq!(uint(&[ebml::VIDEO, ebml::DEFAULT_DURATION]), None);
        assert_eq!(find_id(&data, DEFAULT_DECODED_FIELD_DURATION), None);
    }
}

#[test]
fn sd_video_states_its_scan_type_full_frame_duration_and_colour() {
    use titles::FrameRate::{F25, F29_97};
    for (resolution, frame_rate, color_space, aspect, width, frame_ns, cicp) in [
        (
            Resolution::R576i,
            F25,
            ColorSpace::Bt470bg,
            (16, 9),
            1024,
            40_000_000,
            5,
        ),
        (
            Resolution::R480i,
            F29_97,
            ColorSpace::Smpte170m,
            (4, 3),
            640,
            33_366_666,
            6,
        ),
    ] {
        let track = MkvTrack::video(&VideoStream {
            resolution,
            frame_rate,
            color_space,
            display_aspect: Some(aspect),
            ..video_stream(0xE0, Codec::Mpeg2)
        });
        // Only a coded picture tells the field order.
        assert_eq!(track.field_order, ebml::FIELD_ORDER_UNDETERMINED);
        let data = header_of(&[track]);
        let uint = |path: &[u32]| track_path_uint(&data, path);
        assert_eq!(uint(&[ebml::DEFAULT_DURATION]), Some(frame_ns));
        // With this element Windows Explorer shows half the frame rate.
        assert_eq!(find_id(&data, DEFAULT_DECODED_FIELD_DURATION), None);
        assert_eq!(uint(&[ebml::VIDEO, ebml::FLAG_INTERLACED]), Some(1));
        assert_eq!(uint(&[ebml::VIDEO, ebml::FIELD_ORDER]), None);
        assert_eq!(uint(&[ebml::VIDEO, ebml::DISPLAY_WIDTH]), Some(width));
        for (id, want) in [
            (ebml::MATRIX_COEFFICIENTS, cicp),
            (ebml::TRANSFER_CHARACTERISTICS, cicp),
            (ebml::PRIMARIES, cicp),
            (ebml::RANGE, 1),
        ] {
            let got = uint(&[ebml::VIDEO, ebml::COLOUR, id]);
            assert_eq!(got, Some(want), "{resolution:?} {id:#x}");
        }
    }
}

// The (TagTrackUID, BPS) pairs of the Tags element; empty without one.
fn parse_bps_tags(data: &[u8]) -> Vec<(u64, u64)> {
    let mut top = segment_children(data).into_iter();
    let Some((_, start, size)) = top.find(|c| c.0 == ebml::TAGS) else {
        return Vec::new();
    };
    let tags = master_children(data, start, size as usize).into_iter();
    tags.map(|(id, start, size)| {
        assert_eq!(id, ebml::TAG);
        let tag = (start, size as usize);
        let text = |id| {
            let (at, n) = descend(data, tag, &[ebml::SIMPLE_TAG, id]).expect("tag text");
            std::str::from_utf8(&data[at..at + n]).unwrap()
        };
        assert_eq!(text(ebml::TAG_NAME), "BPS");
        let targets = descend(data, tag, &[ebml::TARGETS]).expect("Targets");
        let uid = child_uint(data, targets, ebml::TAG_TRACK_UID).expect("TagTrackUID");
        (uid, text(ebml::TAG_STRING).parse().unwrap())
    })
    .collect()
}

// TrackUIDs of the first two tracks.
const UID_1: u64 = 0x100_0001;
const UID_2: u64 = 0x100_0002;

// BPS divides by the duration the source declares, else by the muxed one.
#[test]
fn bps_tags_use_the_declared_else_the_muxed_duration() {
    // 2000 and 500 bytes over 2 s of blocks, declared as 10 s.
    let tracks = [make_video_track(), make_audio_track()];
    let mut out = Cursor::new(Vec::new());
    let mut muxer = MkvMuxer::new(&mut out, &tracks, None, 10.0, &[]).unwrap();
    for (track, pts, key, len) in [
        (0, 0, true, 1000),
        (1, 0, false, 500),
        (0, 2_000_000_000, true, 1000),
    ] {
        muxer
            .write_frame(track, pts, key, &vec![0xAB; len], None, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    assert_eq!(parse_bps_tags(out.get_ref()), [(UID_1, 1600), (UID_2, 400)]);

    // Ten 40 ms frames run to the END of the last one.
    let data = finish_written(&[make_video_track()], |m| {
        for i in 0..10 {
            m.write_frame(
                0,
                i * 40_000_000,
                true,
                &[0xAB; 500],
                Some(40_000_000),
                None,
            )
            .unwrap();
        }
    })
    .unwrap();
    assert_eq!(find_duration_ticks(&data), Some(4000.0));
    assert_eq!(parse_bps_tags(&data), [(UID_1, 100_000)]);

    let one_frame = [(0, 0, true, vec![0xAB; 1000])];
    let (data, _) = mux_to_bytes(&[make_video_track()], &[], &one_frame);
    assert!(parse_bps_tags(&data).is_empty(), "no duration, no rate");
}

// Muxes `frames` as a `codec` track declared with `declared` channels. Channels must be `want`,
// with a warning exactly when that contradicts a declared count. Returns the events.
#[track_caller]
fn check_channels(
    codec: &'static str,
    declared: u8,
    frames: &[&[u8]],
    want: u8,
) -> Vec<crate::testlog::CapturedEvent> {
    let audio = MkvTrack {
        codec_id: codec,
        channels: declared,
        ..make_audio_track()
    };
    let tracks = [make_video_track(), audio];
    let (data, events) = crate::testlog::capture(|| {
        finish_written(&tracks, |m| {
            m.write_frame(0, 0, true, &[1, 2], None, None).unwrap();
            for (i, frame) in frames.iter().enumerate() {
                let pts = i as i64 * 32_000_000;
                m.write_frame(1, pts, false, frame, None, None).unwrap();
            }
        })
        .unwrap()
    });
    let channels = descend(
        &data,
        track_entries(&data)[1],
        &[ebml::AUDIO, ebml::CHANNELS],
    );
    let row = format!("{codec} declared {declared}, {} frames", frames.len());
    assert_eq!(channels.map(|(at, _)| data[at]), Some(want), "{row}");
    let wrong = declared > 0 && declared != want;
    let warned = warnings_saying(&events, "declared with");
    assert_eq!(warned, usize::from(wrong), "{row}");
    events
}

/// The counts are per spec; do not change one without a spec citation proving otherwise:
/// 11172-3 §2.4.2.3 (mode '11' is 1 channel, the others 2), 13818-3 §2.5.2.13 (an extension
/// stream is not in the muxed track) and §2.5.3.1 (multichannel only with a valid CRC).
#[test]
fn mp2_channels_come_from_the_bitstream() {
    use packetizer::test_util::mp2::{MC_3_2_LFE, Mc, STEREO_256, Spec, write};
    // Layer II allows one channel only up to 192 kbit/s.
    const MONO_192: Spec = Spec {
        mode: 0b11,
        bitrate_index: 0b1010,
        ..STEREO_256
    };
    const DUAL: Spec = Spec {
        mode: 0b10,
        ..STEREO_256
    };
    let with_mc = |base: Spec, mc: Mc| {
        let mc = Some(mc);
        write(Spec { mc, ..base }).0
    };
    let ext = Mc {
        ext: true,
        ..MC_3_2_LFE
    };
    let ext_stereo = with_mc(STEREO_256, ext);
    let ext_mono = with_mc(MONO_192, ext);
    let ext_dual = with_mc(DUAL, ext);
    let five_one = with_mc(STEREO_256, MC_3_2_LFE);
    let three_0 = Mc {
        centre: 0b01,
        surround: 0b00,
        lfe: false,
        ..MC_3_2_LFE
    };
    let three_0 = with_mc(STEREO_256, three_0);
    // Ancillary data that only looks like a multichannel header.
    let lookalike = Spec {
        bad_mc_crc: true,
        ..STEREO_256
    };
    let lookalike = with_mc(lookalike, MC_3_2_LFE);
    let (stereo, mono) = (write(STEREO_256).0, write(MONO_192).0);
    let zeros = vec![0u8; five_one.len()];
    // Ends inside the Layer II allocation.
    let cut = &five_one[..20];

    // (declared, frames, count read; `None` leaves the declared one)
    type Row<'a> = (u8, &'a [&'a [u8]], Option<u8>);
    let rows: [Row; 15] = [
        (6, &[&ext_stereo], Some(2)),
        (6, &[&ext_mono], Some(1)),
        (6, &[&ext_dual], Some(2)),
        (6, &[&five_one, &five_one, &five_one], Some(6)),
        (2, &[&five_one, &five_one, &five_one], Some(6)),
        (6, &[&three_0, &three_0, &three_0], Some(3)),
        (2, &[&stereo], Some(2)),
        (1, &[&mono], Some(1)),
        (2, &[&mono], Some(1)),
        (6, &[&lookalike], Some(2)),
        (6, &[&zeros, &five_one, &five_one, &five_one], Some(6)),
        (6, &[cut], None),
        (6, &[cut, &stereo], Some(2)),
        (6, &[&[0; 8]], None),
        (6, &[&[0; 8], &ext_stereo], Some(2)),
    ];
    for (i, (declared, frames, read)) in rows.into_iter().enumerate() {
        let want = read.unwrap_or(declared);
        let events = check_channels(ebml::CODEC_MP2, declared, frames, want);
        // A settled track leaves one line of evidence, also when nothing was wrong.
        let evidence: Vec<&str> = events
            .iter()
            .filter(|e| e.target == "freemkv::diag")
            .map(|e| e.message())
            .filter(|m| m.contains("tag=mp2.channels"))
            .collect();
        assert_eq!(evidence.len(), usize::from(read.is_some()), "row {i}");
        let counts = format!("declared={declared} stored={want}");
        assert!(evidence.iter().all(|m| m.contains(&counts)), "{evidence:?}");
    }
}

// AC-3 BSI prefixes (bsid 8): 2/0, and 3/2 with the LFE.
const AC3_2_0: [u8; 8] = [0x0B, 0x77, 0, 0, 0, 8 << 3, 0x40, 0];
const AC3_5_1: [u8; 8] = [0x0B, 0x77, 0, 0, 0, 8 << 3, 0xE1, 0];

// The first readable frame gives the count. With none, the declared one stands, or the
// Matroska default of 1, which is then said to be unknown.
#[test]
fn channels_come_from_the_first_readable_frame() {
    use packetizer::test_util::dts::dts_au;
    let hd_7_1 = dts_au(9, 1, false, Some(8));
    let es_6_1 = dts_au(9, 2, true, None);
    let core_5_1 = dts_au(9, 1, false, None);
    let stereo = dts_au(2, 0, false, None);
    let junk = [0u8; 16];
    let eac3 = |head: &[u8]| {
        let mut unit = head.to_vec();
        unit.resize(128, 0);
        unit
    };
    let eac3_5_1 = eac3(&[0x0B, 0x77, 0x00, 0x3F, 0x3F, 0x80]);
    let eac3_2_0 = eac3(&[0x0B, 0x77, 0x00, 0x3F, 0x34, 0x80]);
    let dependent = eac3(&[0x0B, 0x77, 0x40, 0x3F, 0x34, 0x80, 0x10, 0x20]);
    let eac3_7_1 = [&eac3_5_1[..], &dependent[..]].concat();
    let rows: [(&'static str, u8, &[&[u8]], u8); 15] = [
        (ebml::CODEC_AC3, 6, &[&AC3_2_0], 2),
        (ebml::CODEC_AC3, 0, &[&AC3_2_0], 2),
        (ebml::CODEC_AC3, 0, &[&[0; 4]], 1),
        (ebml::CODEC_DTS, 0, &[&hd_7_1], 8),
        (ebml::CODEC_DTS, 6, &[&hd_7_1], 8),
        (ebml::CODEC_DTS, 6, &[&es_6_1], 7),
        (ebml::CODEC_DTS, 6, &[&core_5_1], 6),
        (ebml::CODEC_DTS, 0, &[&junk, &hd_7_1], 8),
        (ebml::CODEC_DTS, 6, &[&junk, &junk, &stereo], 2),
        (ebml::CODEC_DTS, 0, &[&hd_7_1, &stereo], 8),
        (ebml::CODEC_DTS, 0, &[&junk], 1),
        (ebml::CODEC_DTS, 6, &[&junk], 6),
        (ebml::CODEC_EAC3, 0, &[&eac3_5_1], 6),
        (ebml::CODEC_EAC3, 6, &[&eac3_2_0], 2),
        (ebml::CODEC_EAC3, 6, &[&eac3_7_1], 8),
    ];
    for (i, (codec, declared, frames, want)) in rows.into_iter().enumerate() {
        let events = check_channels(codec, declared, frames, want);
        let unknown = warnings_saying(&events, "channel count is unknown");
        assert_eq!(unknown, usize::from(want == 1), "row {i}");
    }
}

#[test]
fn a_dolby_vision_track_declares_its_configuration() {
    let config = dolby_vision_config(7, 6, true, 0);
    let data = header_of(&[MkvTrack {
        dv_config: Some(config.clone()),
        ..make_video_track()
    }]);
    let mapping = ebml::BLOCK_ADDITION_MAPPING;
    let kind = track_path_uint(&data, &[mapping, ebml::BLOCK_ADD_ID_TYPE]);
    assert_eq!(kind, Some(0x6476_6343), "dvcC");
    let record = track_path_body(&data, &[mapping, ebml::BLOCK_ADD_ID_EXTRA_DATA]);
    assert_eq!(record, Some(&config[..]));
}

// A subset SPS (NAL type 15) and a PPS of the dependent view.
const MVC_SPS: [u8; 6] = [0x6F, 0x80, 0x00, 0x33, 0x11, 0x22];
const MVC_PPS: [u8; 3] = [0x68, 0xEE, 0x3C];

fn mvc_track() -> MkvTrack {
    MkvTrack {
        mvc_params: Some((MVC_SPS.to_vec(), MVC_PPS.to_vec())),
        ..make_video_track()
    }
}

// The byte layout of ISO/IEC 14496-15 §7.6.2, for sets that fit its 16-bit length fields.
#[test]
fn mvc_record_layout_and_length_limits() {
    // Version, profile, compatibility and level of the subset SPS, 4-byte lengths, one SPS.
    let head = [1, 0x80, 0x00, 0x33, 0xBF, 1, 0, 6];
    let want = [&head[..], &MVC_SPS[..], &[1, 0, 3][..], &MVC_PPS[..]].concat();
    assert_eq!(mvc_decoder_config_record(&MVC_SPS, &MVC_PPS), Some(want));
    // 300 = 0x012C: both bytes of the length count.
    let long = mvc_decoder_config_record(&MVC_SPS[..4], &[0xAA; 300]).unwrap();
    assert_eq!(long[long.len() - 302..][..2], [1, 44]);

    for (sps, pps, fits) in [
        (4, 2, true),
        (3, 2, false),
        (4, 0, false),
        (4, 0xFFFF, true),
        (4, 0x1_0000, false),
        (0xFFFF, 2, true),
        (0x1_0000, 2, false),
    ] {
        let record = mvc_decoder_config_record(&vec![0x6F; sps], &vec![0x68; pps]);
        assert_eq!(record.is_some(), fits, "{sps}/{pps}");
    }
}

// A 3D track says so in its CodecPrivate (avcC, then an mvcC block: size, name, record), its
// MaxBlockAdditionID and a mapping. A 2D track has neither of the last two.
#[test]
fn an_mvc_track_declares_its_dependent_view() {
    let avcc = [
        0x01, 0x64, 0x00, 0x33, 0xFF, 0xE1, 0x00, 0x05, 0x67, 0x64, 0x00, 0x33, 0x99,
    ];
    let data = header_of(&[MkvTrack {
        codec_private: Some(avcc.to_vec()),
        ..mvc_track()
    }]);
    let record = mvc_decoder_config_record(&MVC_SPS, &MVC_PPS).unwrap();
    assert_eq!(record.len(), 20);
    let private = [&avcc[..], &[0, 0, 0, 24][..], &b"mvcC"[..], &record[..]].concat();
    let written = track_entry_child_body(&data, ebml::CODEC_PRIVATE);
    assert_eq!(written, Some(&private[..]));

    let mapping = ebml::BLOCK_ADDITION_MAPPING;
    for (path, want) in [
        (&[ebml::MAX_BLOCK_ADDITION_ID][..], 2),
        (&[mapping, ebml::BLOCK_ADD_ID_VALUE][..], 2),
        (&[mapping, ebml::BLOCK_ADD_ID_TYPE][..], 0x6D76_6343),
    ] {
        assert_eq!(track_path_uint(&data, path), Some(want), "{path:#x?}");
    }
    let extra = track_path_body(&data, &[mapping, ebml::BLOCK_ADD_ID_EXTRA_DATA]);
    assert_eq!(extra, Some(&record[..]));

    let flat = header_of(&[make_video_track()]);
    for id in [mapping, ebml::MAX_BLOCK_ADDITION_ID] {
        assert_eq!(track_entry_child_body(&flat, id), None, "{id:#x}");
    }
}

#[test]
fn dependent_views_ride_in_block_groups_of_a_track_that_maps_them() {
    let write = |track: MkvTrack| {
        finish_written(&[track], |m| {
            let (key, p) = ([0xDE, 0xAD, 0xBE, 0xEF], [0xCA, 0xFE]);
            m.write_frame(0, 0, true, &[0x65, 1, 2], None, Some(&key))
                .unwrap();
            m.write_frame(0, 40_000_000, false, &[0x41, 3], None, Some(&p))
                .unwrap();
        })
        .unwrap()
    };
    let data = write(mvc_track());
    // BlockAddID 2, then the BlockAdditional.
    let units: [&[u8]; 2] = [
        &[0xEE, 0x81, 2, 0xA5, 0x84, 0xDE, 0xAD, 0xBE, 0xEF],
        &[0xEE, 0x81, 2, 0xA5, 0x82, 0xCA, 0xFE],
    ];
    for unit in units {
        assert!(data.windows(unit.len()).any(|w| w == unit), "{unit:x?}");
    }
    // The track's default duration, and a reference from the second picture to the keyframe.
    let groups: Vec<_> = all_block_groups(&data)
        .iter()
        .map(|g| (g.track, g.duration, g.rel_ts, g.reference))
        .collect();
    assert_eq!(groups, [(1, 417, 0, None), (1, 417, 400, Some(-400))]);

    // Without a mapping only the base view is written.
    let data = write(make_video_track());
    assert_eq!(all_simple_block_tracks(&data), [1, 1]);
    assert_eq!(find_id(&data, ebml::BLOCK_ADDITIONS), None);
}

#[test]
fn codec_private_is_written_as_given_or_left_out() {
    let cases: [(Codec, &str, &[u8]); 4] = [
        (
            Codec::H264,
            ebml::CODEC_H264,
            &[1, 0x64, 0, 0x28, 0xFF, 0xE1, 0, 4],
        ),
        (
            Codec::Hevc,
            ebml::CODEC_HEVC,
            &[1, 1, 0x60, 0, 0, 0, 0x90, 0, 0x5A],
        ),
        (
            Codec::Vc1,
            ebml::CODEC_VC1,
            &[0x28, 0, 0, 0, 0x80, 7, 0, 0, 0x38, 4],
        ),
        (
            Codec::Mpeg2,
            ebml::CODEC_MPEG2,
            &[0, 0, 1, 0xB3, 0x14, 0, 0xF0, 0xC4],
        ),
    ];
    for (codec, id, private) in cases {
        let data = header_of(&[MkvTrack {
            codec_private: Some(private.to_vec()),
            ..MkvTrack::video(&video_stream(0xE0, codec))
        }]);
        let body = |path: &[u32]| track_path_body(&data, path);
        assert_eq!(body(&[ebml::CODEC_PRIVATE]), Some(private), "{codec:?}");
        assert_eq!(body(&[ebml::VIDEO, ebml::CODEC_PRIVATE]), None);
        assert_eq!(body(&[ebml::CODEC_ID]), Some(id.as_bytes()), "{codec:?}");
    }
    let data = header_of(&[make_audio_track()]);
    assert_eq!(track_entry_child_body(&data, ebml::CODEC_PRIVATE), None);
}

// The Chapters entry of the SeekHead, which only a title with chapters has.
#[test]
fn seekhead_chapters_entry_resolves_to_the_chapters_element() {
    let chapters = [0.0, 300.0].map(|time_secs| Chapter {
        time_secs,
        name: "Chapter".into(),
    });
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &chapters, &frames_for(10.0, 1.0));
    let (_, segment) = locate_segment(&data);
    let entries = parse_seekhead(&data);
    let entry = entries.iter().find(|e| e.0 == ebml::CHAPTERS);
    let at = segment + entry.expect("a CHAPTERS entry").1 as usize;
    let (id, ..) = ebml::read_element_header(&mut Cursor::new(&data[at..])).unwrap();
    assert_eq!(id, ebml::CHAPTERS);
}

// Aspect terms and sizes come from the disc or the caller: a zero or an overflow keeps the
// pixel size.
#[test]
fn display_size_follows_the_aspect_or_keeps_the_pixel_size() {
    for (resolution, aspect, want) in [
        (Resolution::R576i, (16, 0), (720, 576)),
        (Resolution::R576i, (0, 9), (720, 576)),
        (Resolution::Unknown, (16, 9), (0, 0)),
        (Resolution::R2160p, (u32::MAX, 1), (3840, 2160)),
        (
            Resolution::R2160p,
            (u32::MAX / 2, u32::MAX / 4),
            (4320, 2160),
        ),
    ] {
        let t = MkvTrack::video(&VideoStream {
            resolution,
            display_aspect: Some(aspect),
            ..video_stream(0xE0, Codec::Mpeg2)
        });
        let got = (t.display_width, t.display_height);
        assert_eq!(got, want, "{resolution:?} {aspect:?}");
    }
}

// A secondary stream is a Dolby Vision enhancement layer or a commentary.
#[test]
fn secondary_streams_are_never_the_default_track() {
    for secondary in [false, true] {
        let video = MkvTrack::video(&VideoStream {
            secondary,
            ..video_stream(0xE0, Codec::Hevc)
        });
        let audio = MkvTrack::audio(&AudioStream {
            secondary,
            ..audio_stream(Codec::Ac3)
        });
        assert_eq!(
            (video.is_default, audio.is_default),
            (!secondary, !secondary)
        );
    }
}

#[test]
fn subtitle_codec_id_distinguishes_vobsub_from_pgs() {
    for (codec, want) in [(Codec::DvdSub, "S_VOBSUB"), (Codec::Pgs, "S_HDMV/PGS")] {
        let s: SubtitleStream = parts::subtitle_stream(0x20, codec);
        assert_eq!(MkvTrack::subtitle(&s).codec_id, want);
    }
}

fn uhd_video(hdr: HdrFormat, color_space: ColorSpace) -> VideoStream {
    VideoStream {
        resolution: Resolution::R2160p,
        hdr,
        color_space,
        ..video_stream(0x1011, Codec::Hevc)
    }
}

// The HDR format alone selects PQ or HLG, also where the disc says BT.709; the matrix and the
// primaries stay those of the colour space.
#[test]
fn the_hdr_format_selects_the_transfer() {
    let bt709 = (CICP_MATRIX_BT709, CICP_PRIMARIES_BT709);
    let bt2020 = (CICP_MATRIX_BT2020NC, CICP_PRIMARIES_BT2020);
    for (space, hdr, (matrix, primaries), transfer) in [
        (ColorSpace::Bt709, HdrFormat::Hdr10, bt709, CICP_TRANSFER_PQ),
        (ColorSpace::Bt709, HdrFormat::Hlg, bt709, CICP_TRANSFER_HLG),
        (
            ColorSpace::Bt709,
            HdrFormat::Sdr,
            bt709,
            CICP_TRANSFER_BT709,
        ),
        (
            ColorSpace::Bt2020,
            HdrFormat::Hdr10,
            bt2020,
            CICP_TRANSFER_PQ,
        ),
        (
            ColorSpace::Bt2020,
            HdrFormat::Hlg,
            bt2020,
            CICP_TRANSFER_HLG,
        ),
        (
            ColorSpace::Bt2020,
            HdrFormat::Sdr,
            bt2020,
            CICP_TRANSFER_BT2020_10,
        ),
    ] {
        let t = MkvTrack::video(&uhd_video(hdr, space));
        let got = (t.colour_matrix, t.colour_transfer, t.colour_primaries);
        assert_eq!(got, (matrix, transfer, primaries), "{space:?} {hdr:?}");
    }
}

#[test]
fn default_duration_is_the_frame_period_of_every_rate() {
    use titles::FrameRate;
    for (frame_rate, want) in [
        (FrameRate::F23_976, Some(41_708_333)),
        (FrameRate::F24, Some(41_666_666)),
        (FrameRate::F25, Some(40_000_000)),
        (FrameRate::F29_97, Some(33_366_666)),
        (FrameRate::F30, Some(33_333_333)),
        (FrameRate::F50, Some(20_000_000)),
        (FrameRate::F59_94, Some(16_683_333)),
        (FrameRate::F60, Some(16_666_666)),
        (FrameRate::Unknown, None),
    ] {
        let data = header_of(&[MkvTrack::video(&VideoStream {
            frame_rate,
            ..video_stream(0xE0, Codec::Hevc)
        })]);
        let got = track_path_uint(&data, &[ebml::DEFAULT_DURATION]);
        assert_eq!(got, want, "{frame_rate:?}");
    }
}

#[test]
fn write_frame_rejects_undeclared_track() {
    let mut muxer = memory_muxer(&[make_video_track()]);
    let err = muxer
        .write_frame(3, 0, true, &[0x65, 0x01], None, None)
        .unwrap_err();
    let want = crate::Error::TrackRange {
        track: 3,
        tracks: 1,
    };
    assert_eq!(crate::error::held(&err), Some(want));
}

// Pictures 1 s apart outrun the 16-bit block offset: the cluster splits on one that is no key.
#[test]
fn forced_split_on_non_key_video_frame_adds_no_cue() {
    let frames: Vec<_> = (0..10)
        .map(|i| (0, i * 1_000_000_000, i == 0, vec![0xAB; 16]))
        .collect();
    let (data, _) = mux_to_bytes(&[make_video_track()], &[], &frames);
    assert!(find_clusters(&data).len() >= 2, "split expected");
    assert_eq!(parse_cues(&data).len(), 1, "only the keyframe is a cue");
}

// A stream without a Matroska CodecID is left out; the others keep their frames.
#[test]
fn mkv_stream_leaves_out_unmappable_codecs() {
    use packetizer::{FrameSink as _, FrameSource as _};
    let audio = |codec| titles::Stream::Audio(parts::audio_stream(0x1100, codec));
    let title = titles::DiscTitle {
        streams: vec![
            titles::Stream::Video(video_stream(0x1011, Codec::H264)),
            audio(Codec::Unknown(0)),
            titles::Stream::Subtitle(parts::subtitle_stream(0x1200, Codec::Srt)),
            audio(Codec::Ac3),
        ],
        codec_privates: vec![None; 4],
        ..titles::DiscTitle::empty()
    };
    let out = std::sync::Arc::new(std::sync::Mutex::new(Cursor::new(Vec::new())));
    let sink = Box::new(SharedWriter(out.clone()));
    let mut s = crate::MkvStream::create(sink, &title, &Default::default()).unwrap();
    s.set_track_timing(1, Default::default()).unwrap();
    for track in 0..4 {
        let data = vec![0x10 + track as u8; 8];
        let frame = pes_frame(track, 0, true, data);
        s.write(&frame).unwrap();
    }
    s.finish().unwrap();
    let bytes = out.lock().unwrap().get_ref().clone();
    let mut back = crate::MkvStream::open(Cursor::new(bytes)).unwrap();
    let codecs: Vec<Codec> = (back.info().streams.iter())
        .map(|s| match s {
            titles::Stream::Video(v) => v.codec,
            titles::Stream::Audio(a) => a.codec,
            titles::Stream::Subtitle(s) => s.codec,
        })
        .collect();
    assert_eq!(codecs, [Codec::H264, Codec::Ac3]);
    let mut got = Vec::new();
    while let Some(f) = back.read().unwrap() {
        got.push((f.track, f.data));
    }
    assert_eq!(got, [(0, vec![0x10; 8]), (1, vec![0x13; 8])]);
}

// The disc's Dolby Vision stream is the EL and RPU only (Dolby TS §7.2.2): profile 7, rpu=1
// el=1 bl=0, the HDR10 base's compatibility id 6. Its level follows the 2160p frame rate.
#[test]
fn a_dolby_vision_enhancement_layer_states_profile_7_and_its_level() {
    use titles::FrameRate as F;
    let config = |frame_rate, secondary| {
        MkvTrack::video(&VideoStream {
            frame_rate,
            secondary,
            ..uhd_video(HdrFormat::DolbyVision, ColorSpace::Bt2020)
        })
        .dv_config
    };
    for (frame_rate, level) in [
        (F::F23_976, 6),
        (F::F24, 6),
        (F::F25, 7),
        (F::F29_97, 7),
        (F::F50, 9),
        (F::F59_94, 9),
        (F::Unknown, 6),
    ] {
        let mut want = vec![1, 0, 7 << 1, (level << 3) | 0b110, 6 << 4];
        want.resize(24, 0);
        assert_eq!(config(frame_rate, true), Some(want), "{frame_rate:?}");
    }
    // The stream of a primary track does not carry its profile: none is claimed.
    assert_eq!(config(F::F23_976, false), None);
}

// A SeekHead entry whose element has no recorded offset is a typed error, not a panic.
#[test]
fn chapters_fixup_without_offset_is_an_error() {
    let chapter = Chapter {
        time_secs: 0.0,
        name: "1".into(),
    };
    let out = Cursor::new(Vec::new());
    let mut m = MkvMuxer::new(out, &[make_video_track()], None, 0.0, &[chapter]).unwrap();
    m.write_frame(0, 0, true, &[0x65, 1], None, None).unwrap();
    m.element_offsets.retain(|&(id, _)| id != ebml::CHAPTERS);
    let e = m.finish().unwrap_err();
    assert_eq!(crate::error::held(&e), Some(crate::Error::Unencodable));
}

// SPU: size, first DCSQ at 4, then each `(delay, commands)` DCSQ chained to the next (the last
// to itself); `pad` trailing bytes.
fn spu_chain(dcsqs: &[(u16, &[u8])], pad: usize) -> Vec<u8> {
    let mut out = vec![0, 0, 0, 4];
    let mut at = 4usize;
    for (i, (delay, cmds)) in dcsqs.iter().enumerate() {
        let len = 4 + cmds.len();
        let next = if i + 1 == dcsqs.len() { at } else { at + len };
        out.extend(delay.to_be_bytes());
        out.extend((next as u16).to_be_bytes());
        out.extend(*cmds);
        at += len;
    }
    out.extend(std::iter::repeat_n(0xEE, pad));
    out
}

// Untrusted SPU chains end, and in time linear in their size: each walk runs on a thread with
// a deadline, so an endless one fails instead of hanging the suite.
#[test]
fn vobsub_display_ends_at_the_stop_command_or_gives_up() {
    // Two DCSQs, the second pointing back to the first, before 4 MiB of no-op commands.
    let mut long_cycle = vec![0u8; 4 << 20];
    (long_cycle[3], long_cycle[7], long_cycle[11]) = (4, 8, 4);
    *long_cycle.last_mut().unwrap() = 0xFF;
    let none = [0xFF];
    let fixed_sizes = [
        0x03, 1, 2, 0x04, 3, 4, 0x05, 1, 2, 3, 4, 5, 6, 0x06, 1, 2, 3, 4, 0x02,
    ];
    for (what, spu, delay) in [
        (
            "a cycle of two",
            vec![0, 16, 0, 4, 0, 0, 0, 10, 1, 0xFF, 0, 0, 0, 4, 1, 0xFF],
            None,
        ),
        ("a long cycle", long_cycle, None),
        (
            "a next DCSQ past the end",
            vec![0, 9, 0, 4, 0, 0, 0, 200, 0xFF],
            None,
        ),
        (
            "a command size past the end",
            vec![0, 12, 0, 4, 0, 0, 0, 4, 7, 0xFF, 0xFF, 2],
            None,
        ),
        ("shorter than its header", vec![0, 3, 0], None),
        (
            "the second DCSQ",
            spu_chain(&[(0, &[1, 0xFF]), (10, &[2, 0xFF])], 0),
            Some(10),
        ),
        (
            "the fourth DCSQ",
            spu_chain(&[(1, &none), (2, &none), (3, &none), (9, &[2])], 0),
            Some(9),
        ),
        (
            "trailing bytes",
            spu_chain(&[(1, &none), (4, &[2])], 1),
            Some(4),
        ),
        // CHG_COLCON: its 2-byte size counts itself and its parameters.
        (
            "a sized command",
            spu_chain(&[(5, &[7, 0, 4, 0xAA, 0xBB, 2, 0xFF])], 0),
            Some(5),
        ),
        (
            "fixed-size commands",
            spu_chain(&[(6, &fixed_sizes)], 0),
            Some(6),
        ),
    ] {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(vobsub_display_ns(&spu)));
        let got = rx.recv_timeout(std::time::Duration::from_secs(5));
        assert_eq!(got, Ok(delay.map(|d: u64| d * SPU_DELAY_NS)), "{what}");
    }
}

// The whole BlockGroup, payloads included, in one buffer.
fn contiguous_block_group(
    track: usize,
    relative_ts: i16,
    data: &[u8],
    extras: BlockExtras,
    additional: Option<&[u8]>,
) -> Vec<u8> {
    let master = |id: u32, body: &[u8]| {
        let mut out = Vec::new();
        ebml::write_id(&mut out, id).unwrap();
        out.extend_from_slice(&ebml::fixed_width_vint8(body.len() as u64));
        out.extend_from_slice(body);
        out
    };
    let (vint, vint_len) = track_vint(track);
    let head = [&vint[..vint_len], &relative_ts.to_be_bytes()[..], &[0][..]].concat();
    let mut body = Vec::new();
    ebml::write_binary(&mut body, ebml::BLOCK, &[&head[..], data].concat()).unwrap();
    if extras.discard_padding_ns != 0 {
        ebml::write_int(&mut body, ebml::DISCARD_PADDING, extras.discard_padding_ns).unwrap();
    }
    if let Some(ticks) = extras.duration_ticks {
        ebml::write_uint(&mut body, ebml::BLOCK_DURATION, ticks).unwrap();
    }
    if let Some(reference) = extras.reference {
        ebml::write_int(&mut body, ebml::REFERENCE_BLOCK, reference).unwrap();
    }
    if let Some(unit) = additional {
        let mut more = Vec::new();
        ebml::write_uint(&mut more, ebml::BLOCK_ADD_ID, 2).unwrap();
        ebml::write_binary(&mut more, ebml::BLOCK_ADDITIONAL, unit).unwrap();
        let more = master(ebml::BLOCK_MORE, &more);
        body.extend(master(ebml::BLOCK_ADDITIONS, &more));
    }
    master(ebml::BLOCK_GROUP, &body)
}

// The BlockGroup written in parts (head, frame, trailer, dependent view) has the bytes of the
// contiguous one, across size widths, track numbers and every optional child.
#[test]
fn scatter_block_group_matches_the_contiguous_build() {
    let payload: Vec<u8> = (0..70_000u32).map(|i| (i * 7) as u8).collect();
    for len in [0usize, 1, 120, 125, 16_380, 16_400, 70_000] {
        for add_len in [None, Some(0usize), Some(3), Some(200), Some(20_000)] {
            for (reference, duration_ticks, discard_padding_ns) in [
                (None, None, 0),
                (Some(-1234), Some(1001), 0),
                (None, Some(48_000), -5_000_000),
                (Some(0), None, 3_000),
            ] {
                for track in [1usize, 127, 300] {
                    let data = &payload[..len];
                    let add = add_len.map(|l| &payload[1000..1000 + l]);
                    let extras = BlockExtras {
                        reference,
                        duration_ticks,
                        discard_padding_ns,
                    };
                    let want = contiguous_block_group(track, -7, data, extras, add);
                    let mut buf = Cursor::new([0u8; GROUP_BYTES]);
                    let head = MkvMuxer::<Cursor<Vec<u8>>>::build_block_group(
                        &mut buf, track, -7, len, extras, add_len,
                    )
                    .unwrap();
                    let (head, tail) = buf.get_ref()[..buf.position() as usize].split_at(head);
                    let got = [head, data, tail, add.unwrap_or(&[])].concat();
                    assert!(got == want, "len {len} add {add_len:?} track {track}");
                }
            }
        }
    }
}

// Counts every seek (position queries included) the muxer makes.
#[derive(Default)]
struct SeekCounting {
    cur: Cursor<Vec<u8>>,
    seeks: usize,
}

impl Write for SeekCounting {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.cur.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for SeekCounting {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.seeks += 1;
        self.cur.seek(pos)
    }
}

// The frame path asks the writer nothing, across many clusters, and its own position is right.
#[test]
fn frames_are_written_without_a_seek_and_the_position_is_tracked() {
    let tracks = [make_video_track(), make_audio_track()];
    let mut muxer = MkvMuxer::new(SeekCounting::default(), &tracks, None, 0.0, &[]).unwrap();
    muxer.writer.seeks = 0;
    for (i, (track, pts, key, data)) in frames_for(30.0, 1.0).iter().enumerate() {
        let duration = i.is_multiple_of(3).then_some(20_000_000);
        muxer
            .write_frame(*track, *pts, *key, data, duration, None)
            .unwrap();
    }
    assert_eq!(muxer.writer.seeks, 0);
    let closed = muxer.cluster_sizes.len();
    assert!(closed >= 10, "{closed} clusters");
    assert_eq!(muxer.pos, muxer.writer.cur.position());
    muxer.finish().unwrap();
}

// A subtitle block whose end is not known yet holds the cap until `finish`, without a seek.
#[test]
fn open_ended_subtitles_are_written_without_a_seek() {
    let vobsub = MkvTrack {
        codec_id: ebml::CODEC_VOBSUB,
        ..make_subtitle_track()
    };
    let tracks = [make_video_track(), make_subtitle_track(), vobsub];
    let mut muxer = MkvMuxer::new(SeekCounting::default(), &tracks, None, 0.0, &[]).unwrap();
    muxer.writer.seeks = 0;
    let set = [0x16u8, 0xAA];
    // One DCSQ at offset 6: delay 0, next = itself, STA_DSP, CMD_END. No stop command.
    let spu = [0u8, 12, 0, 6, 0xAB, 0xCD, 0, 0, 0, 6, 0x01, 0xFF];
    let mut open = Vec::new();
    for i in 0..20i64 {
        let at = i * 1_000_000_000;
        muxer.write_frame(0, at, true, &[0xAA], None, None).unwrap();
        for (track, data, cap) in [
            (1, &set[..], PGS_OPEN_END_TICKS),
            (2, &spu[..], VOBSUB_OPEN_END_TICKS),
        ] {
            muxer
                .write_frame(track, at + 500_000_000, true, data, None, None)
                .unwrap();
            open.push((muxer.pos as usize - 3, cap));
        }
    }
    assert_eq!(muxer.writer.seeks, 0);
    let written = muxer.writer.cur.get_ref();
    for &(at, cap) in &open {
        assert_eq!(written[at..at + 3], cap.to_be_bytes()[5..], "at {at}");
    }
    muxer.finish().unwrap();
}

#[test]
fn finish_does_not_seek_per_cue() {
    let mut sink = SeekCounting::default();
    let mut muxer = MkvMuxer::new(&mut sink, &[make_video_track()], None, 0.0, &[]).unwrap();
    for i in 0..200i64 {
        muxer
            .write_frame(0, i * 3_000_000_000, true, &[0x65, 1], None, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    assert!(sink.seeks < 600, "{} seeks", sink.seeks);
}

const UNKNOWN_SIZE: [u8; 8] = [0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];

// A file cut short has the unknown size in its Segment and Clusters, and reads back whole.
// `finish` writes the exact sizes over them: RFC 9559 allows an unknown Segment size only for
// live output, and mkvmerge hangs on it.
#[test]
fn sizes_are_unknown_until_finish_then_exact() {
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(20.0, 1.0);
    let mut muxer = memory_muxer(&tracks);
    for (track, pts, key, data) in &frames {
        muxer
            .write_frame(*track, *pts, *key, data, None, None)
            .unwrap();
    }
    let cut = muxer.writer.into_inner();
    let (_, segment) = locate_segment(&cut);
    assert_eq!(cut[segment - 8..segment], UNKNOWN_SIZE);
    let mut s = crate::stream::MkvStream::open(Cursor::new(cut.clone())).unwrap();
    let mut read = 0;
    while packetizer::FrameSource::read(&mut s).unwrap().is_some() {
        read += 1;
    }
    assert_eq!(read, frames.len());

    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let size = ebml::fixed_width_vint8((data.len() - segment) as u64);
    assert_eq!(data[segment - 8..segment], size);
    let clusters = find_clusters(&data);
    assert!(clusters.len() >= 9, "{} clusters", clusters.len());
    let first = clusters[0].0 - 12;
    let mut next = first;
    let mut patched = cut.clone();
    for &(body, size, _) in &clusters {
        assert_eq!(body - 12, next, "clusters are contiguous");
        assert_eq!(cut[body - 8..body], UNKNOWN_SIZE);
        patched[body - 8..body].copy_from_slice(&ebml::fixed_width_vint8(size));
        next = body + size as usize;
    }
    assert_eq!(
        next,
        cut.len(),
        "the last cluster ends where the Cues begin"
    );
    assert!(
        data[first..next] == patched[first..],
        "only the size fields differ"
    );
}

const VC1_SEQ: [u8; 10] = [0x00, 0x00, 0x01, 0x0F, 0xC0, 0, 0, 0, 0, 0];
const VC1_ENTRY: [u8; 6] = [0x00, 0x00, 0x01, 0x0E, 0x40, 0x00];
const VC1_I: u8 = 0xC0;
const VC1_P: u8 = 0x00;
const VC1_B: u8 = 0x80;
// One 24 fps frame.
const FILM_NS: i64 = 41_666_667;

// A progressive advanced-profile VC-1 track, its sequence header and entry point in the
// WVC1 BITMAPINFOHEADER.
fn vc1_track() -> MkvTrack {
    let mut private = vec![0u8; 40];
    private[16..20].copy_from_slice(b"WVC1");
    private.extend_from_slice(&VC1_SEQ);
    private.extend_from_slice(&VC1_ENTRY);
    MkvTrack {
        codec_private: Some(private),
        ..MkvTrack::video(&video_stream(0xE0, Codec::Vc1))
    }
}

fn vc1_pic(ptype: u8) -> Vec<u8> {
    vec![0x00, 0x00, 0x01, 0x0D, ptype]
}

// `frames` (track, PTS in ns, keyframe, data) muxed as a file stamped `app`, with the events
// the mux logged.
fn mux_stamped(
    app: &str,
    tracks: &[MkvTrack],
    frames: &[(usize, i64, bool, Vec<u8>)],
) -> (Vec<u8>, Vec<crate::testlog::CapturedEvent>) {
    crate::testlog::capture(|| {
        let mut out = Cursor::new(Vec::new());
        let mut muxer = MkvMuxer::new_with_app(&mut out, tracks, &[], None, 0.0, &[], app).unwrap();
        for (track, pts, key, data) in frames {
            muxer
                .write_frame(*track, *pts, *key, data, None, None)
                .unwrap();
        }
        muxer.finish().unwrap();
        out.into_inner()
    })
}

// The PTS of every frame of the first track as this crate reads them back.
fn read_back_pts(data: &[u8]) -> Vec<i64> {
    let mut s = crate::stream::MkvStream::open(Cursor::new(data.to_vec())).unwrap();
    let mut out = Vec::new();
    while let Some(f) = packetizer::FrameSource::read(&mut s).unwrap() {
        if f.track == 0 {
            out.push(f.pts);
        }
    }
    out
}

// The last stamp whose VC-1 blocks hold PTS: a reader takes them as they are.
const PTS_STAMPED: &str = "freemkv 1.8.11 (g0000000)";

// A `V_MS/VFW/FOURCC` block timestamp is read as DTS: the blocks rise in decode order, each B
// at its own PTS and each P one anchor back, and the reader rebuilds the PTS from them.
#[test]
fn vc1_vfw_blocks_carry_decode_order_timestamps_and_read_back_their_pts() {
    let track = vc1_track();
    assert_eq!(track.codec_id, ebml::CODEC_VC1);
    // Decode order; display slots one frame (3 750 ticks of 90 kHz) apart from 1 s.
    let pictures = [
        (1, VC1_I),
        (4, VC1_P),
        (2, VC1_B),
        (3, VC1_B),
        (7, VC1_P),
        (5, VC1_B),
        (6, VC1_B),
    ];
    let pts = |slot: i64| packetizer::codec::pts_to_ns(90_000 + slot * 3_750);
    let mut frames = pictures.map(|(slot, ptype)| (0, pts(slot), ptype == VC1_I, vc1_pic(ptype)));
    frames[0].3 = [&VC1_SEQ[..], &VC1_ENTRY[..], &vc1_pic(VC1_I)[..]].concat();
    let (data, _) = mux_stamped(OWN_APP, &[track], &frames);

    let blocks = block_ticks(&data);
    assert_eq!(blocks.len(), pictures.len());
    assert_rising(&blocks);
    let tick = |slot| pts(slot) / 100_000;
    let got: Vec<i64> = blocks[1..].iter().map(|b| b - blocks[1]).collect();
    let want: Vec<i64> = (1..=6).map(|slot| tick(slot) - tick(1)).collect();
    assert_eq!(got, want);

    let back = read_back_pts(&data);
    assert_eq!(back.len(), pictures.len());
    for (got, (slot, _)) in back.iter().zip(pictures) {
        let off = (got - back[0]) - (pts(slot) - pts(1));
        assert!(off.abs() <= 100_000, "slot {slot} is {off} ns off");
    }
}

// VC-1 blocks hold PTS up to 1.8.11 and in the older builds that wrote a bare "freemkv", and
// read back as stamped. From 1.8.12 on they hold DTS: the I takes the P's block timestamp.
#[test]
fn vc1_block_timestamps_are_read_by_the_release_that_wrote_them() {
    let frames = [
        (0, 0, true, vc1_pic(VC1_I)),
        (0, FILM_NS, false, vc1_pic(VC1_P)),
    ];
    for (app, holds_pts) in [
        (PTS_STAMPED, true),
        ("freemkv", true),
        ("freemkv 1.8.12 (g0000000)", false),
        ("freemkv 1.9.0 (g0000000)", false),
        (OWN_APP, false),
    ] {
        let (data, _) = mux_stamped(app, &[vc1_track()], &frames);
        let back = read_back_pts(&data);
        let blocks: Vec<i64> = block_ticks(&data).iter().map(|t| t * 100_000).collect();
        assert_eq!(blocks.len(), 2, "{app}");
        if holds_pts {
            assert_eq!(back, blocks, "{app}: block timestamps are the PTS");
        } else {
            assert_eq!(back[0], blocks[1], "{app}: the I is shown at the P's DTS");
            assert!(back[1] > back[0], "{app}: {back:?}");
        }
    }
}

// A VC-1 title from 1 s on whose first picture is followed by over 1 s of audio (the hold cap),
// then by `pictures` (display slot, type).
fn capped_opening(pictures: &[(i64, u8)]) -> Vec<(usize, i64, bool, Vec<u8>)> {
    const START: i64 = 1_000_000_000;
    let mut frames = vec![(0, START, true, vc1_pic(VC1_I))];
    frames.extend((0..40).map(|i| (1, START + i * 32_000_000, true, vec![0u8; 8])));
    let picture = |&(slot, ptype): &(i64, u8)| (0, START + slot * FILM_NS, false, vc1_pic(ptype));
    frames.extend(pictures.iter().map(picture));
    frames
}

// VfW block timestamps rise also where two decode timestamps fall in one Matroska tick: the
// hold cap and pictures sharing one PTS both bring them that close.
#[test]
fn vc1_block_timestamps_rise_strictly_after_rounding_to_the_tick() {
    const S: i64 = 1_000_000_000;
    let capped = capped_opening(&[(3, VC1_P), (1, VC1_B), (2, VC1_B), (6, VC1_P)]);
    let same_pts = vec![
        (0, S, true, vc1_pic(VC1_I)),
        (0, S, false, vc1_pic(VC1_P)),
        (0, S, false, vc1_pic(VC1_P)),
        (0, S + FILM_NS, false, vc1_pic(VC1_P)),
    ];
    for (frames, pictures) in [(capped, 5), (same_pts, 4)] {
        let (data, _) = mux_stamped(PTS_STAMPED, &[vc1_track(), make_audio_track()], &frames);
        // This stamp hands the block timestamps back as they are.
        let blocks = read_back_pts(&data);
        assert_eq!(blocks.len(), pictures);
        assert_rising(&blocks);
    }
}

// The hold cap puts the first two blocks one tick apart. That step is no frame period: the last
// anchor, which no later one places, still comes one frame after the last picture.
#[test]
fn vc1_blocks_a_tick_apart_do_not_become_the_frame_period_on_read_back() {
    let frames = capped_opening(&[
        (3, VC1_P),
        (1, VC1_B),
        (2, VC1_B),
        (6, VC1_P),
        (4, VC1_B),
        (5, VC1_B),
    ]);
    let tracks = [vc1_track(), make_audio_track()];
    let (data, _) = mux_stamped("freemkv 1.8.12 (g0000000)", &tracks, &frames);
    let back = read_back_pts(&data);
    assert_eq!(back.len(), 7);
    let step = back[4] - back[6];
    assert!((step - FILM_NS).abs() <= 200_000, "{step} ns: {back:?}");
}

// Decode timestamps that had to be corrected are reported at the end; a clean track says nothing.
#[test]
fn corrected_vc1_decode_timestamps_are_reported_at_finish() {
    for (slots, want) in [([1i64, 1, 1], Some(("1", "0"))), ([1, 2, 3], None)] {
        let types = [VC1_I, VC1_P, VC1_P];
        let frames = [0, 1, 2].map(|i| (0, slots[i] * FILM_NS, i == 0, vc1_pic(types[i])));
        let (_, events) = mux_stamped(PTS_STAMPED, &[vc1_track()], &frames);
        let reported: Vec<_> = events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN)
            .filter_map(|e| {
                e.field("dts_order_violations")
                    .zip(e.field("dts_hold_overflow"))
            })
            .collect();
        assert_eq!(reported, Vec::from_iter(want), "{slots:?}");
    }
}

// Block timestamps (ns, first block 0) of a VC-1 track whose pictures, in decode order, sit
// at these display slots of one frame each, within the marks of one long clip that their
// byte offsets name (so a timestamp far off its neighbours is kept, not trimmed).
fn vc1_blocks_at_slots(slots: &[i64]) -> Vec<i64> {
    vc1_blocks(slots, true, &[])
}

// `vc1_blocks_at_slots`, with or without the clip's marks. `heard[i]` is the slot of an
// audio frame written after picture `i`; empty for a title without audio.
fn vc1_blocks(slots: &[i64], clips: bool, heard: &[i64]) -> Vec<i64> {
    let pts = |slot: i64| 100_000_000_000 + slot * FILM_NS;
    let mut tracks = vec![vc1_track()];
    if !heard.is_empty() {
        tracks.push(make_audio_track());
    }
    let mut out = Cursor::new(Vec::new());
    let mut muxer =
        MkvMuxer::new_with_app(&mut out, &tracks, &[], None, 0.0, &[], PTS_STAMPED).unwrap();
    if clips {
        muxer.set_clips(&[titles::Clip {
            feed_span: Some((0, 1 << 30)),
            ..parts::clip("00000", 100 * 45_000, 4000 * 45_000)
        }]);
    }
    for (i, &slot) in slots.iter().enumerate() {
        // I P B B P B B ...
        let picture = vc1_pic(match i {
            0 => VC1_I,
            _ if i % 3 == 1 => VC1_P,
            _ => VC1_B,
        });
        let byte = Some(i as u64 * 10_000);
        muxer
            .write_frame_at(0, pts(slot), i == 0, &picture, None, None, byte, None)
            .unwrap();
        if let Some(&at) = heard.get(i) {
            muxer
                .write_frame(1, pts(at), false, &[0u8; 100], None, None)
                .unwrap();
        }
    }
    muxer.finish().unwrap();
    read_back_pts(out.get_ref())
}

// Damaged timestamps minutes ahead of their neighbours, in any order, do not hold the pictures
// after them there: from the next B on every block is where it is in the undamaged stream.
#[test]
fn vc1_blocks_recover_after_timestamps_far_ahead() {
    let good = [1i64, 4, 2, 3, 7, 5, 6, 10, 8, 9, 13, 11, 12, 16, 14, 15];
    let want = vc1_blocks_at_slots(&good);
    assert_rising(&want);
    // Whether the very next good picture is back within the reorder depth, too.
    let rows: [(&[i64], bool); 5] = [
        (&[5_000], true),
        (&[5_000, 5_010], true),
        (&[5_000, 4_000], false),
        (&[5_000, 5_120], false),
        (&[5_000, 9_000], false),
    ];
    for (damaged, at_once) in rows {
        let next = 4 + damaged.len();
        let mut slots = good;
        slots[4..next].copy_from_slice(damaged);
        let got = vc1_blocks_at_slots(&slots);
        assert_eq!(got.len(), good.len());
        let off = |i: usize| (got[i] - want[i]).abs();
        let back = (8..good.len()).all(|i| off(i) <= 100_000);
        assert!(back, "{damaged:?}: {got:?}, undamaged {want:?}");
        if at_once {
            let near = (next..8).all(|i| off(i) <= 2 * FILM_NS + 200_000);
            assert!(near, "{damaged:?}: {got:?}, undamaged {want:?}");
            assert_rising(&got[next..]);
        }
    }
}

// When more than a second is lost behind the damage the return cannot be told from other
// damage, but the pictures after it are still not held at the damaged timestamp.
#[test]
fn vc1_blocks_are_not_pinned_when_content_is_lost_behind_a_damaged_timestamp() {
    let slots = [1i64, 4, 2, 3, 5_000, 5_010, 86, 90, 88, 89, 93, 91, 92];
    let got = vc1_blocks_at_slots(&slots);
    assert_eq!(got.len(), slots.len());
    // Block 1 is stamped at the first slot. A decode timestamp is at most one anchor back.
    for (block, slot) in got.iter().zip(slots).skip(7) {
        let off = (block - got[1] - (slot - slots[0]) * FILM_NS).abs();
        assert!(
            off <= 4 * FILM_NS + 200_000,
            "slot {slot}: {off} ns, {got:?}"
        );
    }
    assert_rising(&got[6..]);
}

// Variable-rate WVC1 holds pictures for seconds, so plain B-picture reorder steps back by
// seconds: I 0, P 3, B 1.5, P 6, B 4.5 s keep their decode timestamps 0, 1.5, 3, 4.5 s.
#[test]
fn sparse_vc1_pictures_are_not_taken_for_damaged_timestamps() {
    let got = vc1_blocks_at_slots(&[1, 73, 37, 145, 109]);
    assert_eq!(got.len(), 5);
    for (block, slot) in got[1..].iter().zip([0i64, 36, 72, 108]) {
        let off = block - got[1] - slot * FILM_NS;
        assert!(off.abs() <= 200_000, "slot {slot}: {off} ns, {got:?}");
    }
}

// Missing content is no damage: the timestamps behind a real gap stay where they are and
// keep rising, and a single picture far behind its neighbours does not step back.
#[test]
fn vc1_blocks_rise_across_a_real_gap_and_a_picture_far_behind() {
    let gap = vc1_blocks_at_slots(&[1, 4, 2, 3, 804, 802, 803, 807, 805, 806, 810, 808, 809]);
    assert_rising(&gap);
    assert!(gap[5] - gap[4] > 30_000_000_000, "{gap:?}");
    assert_rising(&vc1_blocks_at_slots(&[
        101, 104, 102, 103, 107, 5, 106, 110, 108, 109,
    ]));
}

#[test]
fn a_vc1_picture_five_seconds_ahead_moves_nothing_else() {
    let mut good = vec![1i64];
    for g in 0..10 {
        good.extend([3 * g + 4, 3 * g + 2, 3 * g + 3]);
    }
    let want = vc1_blocks(&good, false, &good);
    let mut slots = good.clone();
    slots[16] += 120;
    let got = vc1_blocks(&slots, false, &good);
    assert_eq!(got.len(), want.len());
    for (i, (a, b)) in got.iter().zip(&want).enumerate().skip(20) {
        let off = (a - b).abs();
        assert!(off <= 4 * FILM_NS + 200_000, "block {i}: {off} ns, {got:?}");
    }
}

#[test]
fn a_flood_of_tiny_frames_does_not_grow_the_vfw_hold() {
    let mut muxer = memory_muxer(&[vc1_track(), make_audio_track()]);
    muxer
        .write_frame(0, 0, true, &vc1_pic(VC1_I), None, None)
        .unwrap();
    for _ in 0..70_000 {
        muxer.write_frame(1, 0, false, &[0], None, None).unwrap();
    }
    assert!(muxer.dts_hold.len() <= 65_536, "{}", muxer.dts_hold.len());
}

#[test]
fn the_vfw_hold_is_bounded_in_bytes() {
    let mut muxer = memory_muxer(&[vc1_track(), make_audio_track()]);
    let open = vc1_pic(VC1_I);
    muxer.write_frame(0, 0, true, &open, None, None).unwrap();
    for _ in 0..10 {
        let big = vec![0; 8 << 20];
        muxer.write_frame(1, 0, false, &big, None, None).unwrap();
        let held: usize = muxer.dts_hold.iter().map(|h| h.data.len()).sum();
        assert!(held <= 64 << 20, "{held} bytes");
    }
}

// The marks trimmed the pictures up to here, and no keyframe follows.
#[test]
fn sound_ahead_of_a_keyframe_that_never_comes_is_held_in_bounded_memory() {
    for (frames, data, view) in [(70_000, 1, 0), (10, 8 << 20, 0), (10, 1, 8 << 20)] {
        let mut muxer = memory_muxer(&[make_video_track(), make_audio_track()]);
        muxer.set_clips(&[seam_clip("1", (100, 200), None)]);
        let (at, late) = (99_500_000_000, 100_100_000_000);
        muxer.write_frame(0, at, true, &[1], None, None).unwrap();
        muxer.write_frame(0, late, false, &[1], None, None).unwrap();
        let (data, view) = (vec![0; data], vec![0; view]);
        let view = (!view.is_empty()).then_some(&view[..]);
        for _ in 0..frames {
            muxer.write_frame(1, late, true, &data, None, view).unwrap();
        }
        let size = |h: &HeldBlock| h.data.len() + h.block_additional.as_ref().map_or(0, Vec::len);
        let held: usize = muxer.pre_key.iter().map(size).sum();
        let count = muxer.pre_key.len();
        assert!(held <= 64 << 20 && count <= 65_536, "{count}: {held} bytes");
        assert!(count > 0);
    }
}

// A TrueHD access unit opening with a major sync whose `format_info` is given.
fn truehd_au(format_info: u32) -> Vec<u8> {
    let mut au = vec![0u8; 32];
    au[4..8].copy_from_slice(&0xF872_6FBAu32.to_be_bytes());
    au[8..12].copy_from_slice(&format_info.to_be_bytes());
    au
}

// A 6-channel presentation of L/R only, and an 8-channel one of 7.1.
const TRUEHD_2_0: u32 = 1 << 15;
const TRUEHD_7_1: u32 = 0x1F;

// `n` times each frame.
fn stretches<'a>(parts: &[(&'a [u8], usize)]) -> Vec<&'a [u8]> {
    let repeated = parts.iter().flat_map(|&(frame, n)| vec![frame; n]);
    repeated.collect()
}

// Channels states the count of the main content. A short bumper or trailer does not decide it,
// and a few frames that state another count (damage, a stray sync word) are no content.
#[test]
fn channels_state_the_main_content() {
    use packetizer::test_util::dts::dts_au;
    for (codec, stereo, multi, n) in [
        (ebml::CODEC_AC3, AC3_2_0.to_vec(), AC3_5_1.to_vec(), 6),
        (
            ebml::CODEC_DTS,
            dts_au(2, 0, false, None),
            dts_au(9, 1, false, Some(8)),
            8,
        ),
        (
            ebml::CODEC_TRUEHD,
            truehd_au(TRUEHD_2_0),
            truehd_au(TRUEHD_7_1),
            8,
        ),
    ] {
        for declared in [n, 1] {
            for (frames, want) in [
                (stretches(&[(&stereo, 20), (&multi, 60)]), n),
                (stretches(&[(&multi, 20), (&stereo, 60)]), 2),
                (stretches(&[(&stereo, 40), (&multi, 3), (&stereo, 20)]), 2),
                (stretches(&[(&multi, 3), (&stereo, 60)]), 2),
            ] {
                check_channels(codec, declared, &frames, want);
            }
        }
    }
}

// DTS frames whose extension states no channel total give way to a larger total read twice on
// the track. Without one they vote with their core's count.
#[test]
fn dts_hd_frames_without_a_readable_total_yield_only_to_a_larger_one() {
    use packetizer::test_util::dts::dts_au;
    let full = dts_au(9, 1, false, Some(8));
    let mut core = full.clone();
    // bStaticFieldsPresent, bit 67 of the extension behind the 96-byte core.
    core[96 + 8] &= !0x10;
    let stereo = dts_au(2, 0, false, None);
    let hd_stereo = dts_au(2, 0, false, Some(2));
    for (frames, want) in [
        (stretches(&[(&full, 20), (&core, 60)]), 8),
        (stretches(&[(&core, 60), (&full, 20)]), 8),
        (stretches(&[(&core, 60), (&full, 3)]), 8),
        (stretches(&[(&full, 3), (&core, 60)]), 8),
        (stretches(&[(&core, 40)]), 6),
        (stretches(&[(&stereo, 20), (&core, 60)]), 6),
        (stretches(&[(&hd_stereo, 20), (&core, 60)]), 6),
        // One larger total alone may be damage.
        (stretches(&[(&core, 60), (&full, 1), (&core, 60)]), 6),
        // The main content still decides.
        (stretches(&[(&core, 20), (&stereo, 60)]), 2),
    ] {
        for declared in [0, 6] {
            check_channels(ebml::CODEC_DTS, declared, &frames, want);
        }
    }
}

// The layout in a generated TrueHD track name is the main content's, told apart by the LFE where
// the count is the same. Any other name is kept.
#[test]
fn a_generated_truehd_name_states_the_main_content_s_layout() {
    // 8-channel presentation bits: L/R, C and LFE.
    const LR: u32 = 1;
    const LRC: u32 = LR | (1 << 1);
    const LFE: u32 = 1 << 2;
    for (name, channels, content, want) in [
        (
            "Dolby TrueHD 2.0",
            2,
            [(TRUEHD_2_0, 20), (TRUEHD_7_1, 60)],
            "Dolby TrueHD 7.1",
        ),
        (
            "Dolby TrueHD Atmos 2.0",
            2,
            [(TRUEHD_2_0, 20), (TRUEHD_7_1, 60)],
            "Dolby TrueHD Atmos 7.1",
        ),
        (
            "Dolby TrueHD",
            2,
            [(TRUEHD_2_0, 20), (TRUEHD_7_1, 60)],
            "Dolby TrueHD",
        ),
        (
            "Isolated Score 2.0",
            2,
            [(TRUEHD_2_0, 20), (TRUEHD_7_1, 60)],
            "Isolated Score 2.0",
        ),
        (
            "Dolby TrueHD 2.0",
            2,
            [(LR, 20), (LRC, 60)],
            "Dolby TrueHD 3.0",
        ),
        (
            "Dolby TrueHD 2.0",
            2,
            [(LR, 20), (LR | LFE, 60)],
            "Dolby TrueHD 2.1",
        ),
        (
            "Dolby TrueHD 2.0",
            2,
            [(LR, 20), (LRC | LFE, 60)],
            "Dolby TrueHD 3.1",
        ),
        (
            "Dolby TrueHD 2.1",
            3,
            [(LR | LFE, 20), (LRC, 60)],
            "Dolby TrueHD 3.0",
        ),
        (
            "Dolby TrueHD 2.1",
            3,
            [(LR | LFE, 60), (LRC, 20)],
            "Dolby TrueHD 2.1",
        ),
        (
            "Dolby TrueHD 2.1",
            3,
            [(LRC, 20), (LR | LFE, 60)],
            "Dolby TrueHD 2.1",
        ),
        (
            "Dolby TrueHD 2.1",
            3,
            [(LRC, 60), (LR | LFE, 20)],
            "Dolby TrueHD 3.0",
        ),
    ] {
        let audio = MkvTrack {
            codec_id: ebml::CODEC_TRUEHD,
            channels,
            name: name.into(),
            ..make_audio_track()
        };
        let mut frames = vec![(0, 0, true, vec![1u8, 2])];
        for (info, n) in content {
            for _ in 0..n {
                let pts = (frames.len() as i64 - 1) * 20_000_000;
                frames.push((1, pts, true, truehd_au(info)));
            }
        }
        let (data, _) = mux_to_bytes(&[make_video_track(), audio], &[], &frames);
        let (at, n) = descend(&data, track_entries(&data)[1], &[ebml::TRACK_NAME]).unwrap();
        let got = std::str::from_utf8(&data[at..at + n]).unwrap();
        assert_eq!(got, want, "{name}: {content:x?}");
    }
}

#[test]
fn an_audio_track_of_unknown_rate_keeps_its_channels_and_depth() {
    let data = header_of(&[MkvTrack {
        codec_id: ebml::CODEC_PCM_BE,
        sample_rate: 0.0,
        channels: 2,
        bit_depth: 16,
        ..make_audio_track()
    }]);
    let uint = |id| track_path_uint(&data, &[ebml::AUDIO, id]);
    assert_eq!(uint(ebml::CHANNELS), Some(2));
    assert_eq!(uint(ebml::BIT_DEPTH), Some(16));
    assert_eq!(uint(ebml::SAMPLING_FREQUENCY), None);
}

#[test]
fn an_unknown_channel_count_or_video_size_is_said() {
    let sound = |channels| MkvTrack {
        codec_id: ebml::CODEC_AAC,
        channels,
        ..make_audio_track()
    };
    let video = |pixel_width| MkvTrack {
        pixel_width,
        ..make_video_track()
    };
    for (i, (track, text, want)) in [
        (sound(0), "channel count is unknown", 1),
        (sound(6), "channel count is unknown", 0),
        (video(0), "size is unknown", 1),
        (video(1920), "size is unknown", 0),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, events) = crate::testlog::capture(|| header_of(&[track]));
        assert_eq!(warnings_saying(&events, text), want, "row {i}: {events:?}");
    }
}

#[test]
fn one_audio_timestamp_far_ahead_does_not_pin_the_frames_after_it() {
    let frames = [
        (0, 0, true),
        (1, 0, false),
        (1, 32_000_000, false),
        (1, 600_000_000_000, false),
        (1, 64_000_000, false),
        (1, 96_000_000, false),
    ]
    .map(|(track, pts, key)| (track, pts, key, vec![0x0B, 0x77]));
    let (data, _) = mux_to_bytes(&[make_video_track(), make_audio_track()], &[], &frames);
    assert_eq!(block_ticks(&data), [0, 0, 320, 6_000_000, 640, 960]);
}

// A title whose first coded picture has the other field order than the rest.
#[test]
fn a_field_order_written_from_the_first_picture_follows_the_majority() {
    use packetizer::codec::FieldOrder::{Bff, Tff};
    for (header, first, rest, want) in [
        (ebml::FIELD_ORDER_BFF, Bff, Tff, ebml::FIELD_ORDER_TFF),
        (ebml::FIELD_ORDER_TFF, Tff, Bff, ebml::FIELD_ORDER_BFF),
    ] {
        let track = MkvTrack {
            codec_id: ebml::CODEC_MPEG2,
            interlaced: true,
            field_order: header,
            ..make_video_track()
        };
        let data = finish_written(&[track], |m| {
            for (i, scan) in [first, rest, rest, rest].into_iter().enumerate() {
                let pts = i as i64 * 40_000_000;
                m.write_frame_at(0, pts, i == 0, &[1, 2, 3], None, None, None, Some(scan))
                    .unwrap();
            }
        })
        .unwrap();
        let order = track_path_uint(&data, &[ebml::VIDEO, ebml::FIELD_ORDER]);
        assert_eq!(order, Some(u64::from(want)));
    }
}

// (PTS in ns, keyframe, duration in ns)
type Picture = (i64, bool, Option<u64>);

// 240 pictures whose PTS steps are `even` and `odd` ns in turn.
fn paced(even: i64, odd: i64) -> Vec<Picture> {
    let pts = |i: i64| i / 2 * (even + odd) + i % 2 * even;
    (0..240).map(|i| (pts(i), i % 12 == 0, None)).collect()
}

// The DefaultDuration of an MPEG-2 track is corrected to the rate its pictures show, and only
// to one that pulldown explains.
#[test]
fn mpeg2_default_duration_is_corrected_only_to_a_rate_the_pictures_show() {
    use packetizer::codec::PictureInfo;
    use packetizer::codec::coding::{CodingType, Mpeg2Coding};
    let mut extreme: Vec<Picture> = vec![(i64::MIN, true, None)];
    extreme.extend((1..120).map(|i| (i * 33_366_667, false, None)));
    // Lost pictures stretch the PTS span; they do not make PAL into film.
    let pal_with_losses: Vec<Picture> = (0..600i64)
        .filter(|i| i % 25 != 12)
        .map(|i| (i * 40_000_000, i % 12 == 0, None))
        .collect();
    let mut film_with_losses: Vec<Picture> = Vec::new();
    let mut pts = 0;
    for i in 0..300 {
        let shown: u64 = if i % 2 == 0 { 33_366_666 } else { 50_049_999 };
        if i % 9 != 4 {
            film_with_losses.push((pts, i % 12 == 0, Some(shown)));
        }
        pts += shown as i64;
    }
    // A field picture on its own is half a frame: the rate stays the frame rate.
    let fields: Vec<Picture> = (0..240)
        .map(|i| (i * 20_000_000, i % 24 == 0, Some(20_000_000)))
        .collect();
    let field = PictureInfo::mpeg2(
        CodingType::P,
        Mpeg2Coding {
            top_field_first: true,
            repeat_first_field: false,
            progressive_frame: false,
            progressive_sequence: false,
            frame_picture: false,
        },
    );
    for (i, (declared, coding, pictures, want)) in [
        // A whole rate is not rewritten to its NTSC partner.
        (41_666_666, None, paced(41_666_667, 41_666_667), 41_666_666),
        (33_333_333, None, paced(33_333_333, 33_333_333), 33_333_333),
        (16_666_666, None, paced(16_666_667, 16_666_667), 16_666_666),
        (33_333_333, None, paced(50_000_000, 33_333_333), 41_666_666),
        (40_000_000, None, paced(33_366_667, 33_366_667), 33_366_666),
        // Film in a 59.94 stream: the period found is a byte longer than the one declared.
        (16_683_333, None, paced(33_366_667, 50_050_000), 41_708_333),
        (33_366_666, None, extreme, 33_366_666),
        (40_000_000, None, pal_with_losses, 40_000_000),
        (33_366_666, None, film_with_losses, 41_708_333),
        (40_000_000, Some(field), fields, 40_000_000),
    ]
    .into_iter()
    .enumerate()
    {
        let track = MkvTrack {
            codec_id: ebml::CODEC_MPEG2,
            codec_private: None,
            default_duration_ns: declared,
            ..make_video_track()
        };
        let data = finish_written(&[track], |m| {
            for (pts, key, shown) in pictures {
                m.write_frame_at_with_padding(0, pts, key, &[1, 2], shown, None, None, coding, 0)
                    .unwrap();
            }
        })
        .unwrap();
        let got = track_path_uint(&data, &[ebml::DEFAULT_DURATION]);
        assert_eq!(got, Some(want), "row {i}");
    }
}

// One timestamp hours ahead, on any track, counts neither for the duration nor for the bit rate.
#[test]
fn a_damaged_timestamp_does_not_set_the_duration() {
    for (second_is_video, damaged) in [(false, 0), (false, 1), (true, 1)] {
        let second = if second_is_video {
            make_video_track()
        } else {
            make_audio_track()
        };
        let mut frames = Vec::new();
        for i in 0..51i64 {
            for track in [0, 1] {
                let video = track == 0 || second_is_video;
                let far = i == 20 && track == damaged;
                let pts = i * 40_000_000 + if far { 18_000_000_000_000 } else { 0 };
                let len = if video { 1000 } else { 100 };
                frames.push((track, pts, video && i == 0, vec![0xAB; len]));
            }
        }
        let (data, _) = mux_to_bytes(&[make_video_track(), second], &[], &frames);
        let row = format!("second is video: {second_is_video}, damaged {damaged}");
        assert_eq!(find_duration_ticks(&data), Some(20_000.0), "{row}");
        let bps = parse_bps_tags(&data);
        assert!(bps.contains(&(UID_1, 204_000)), "{row}: {bps:?}");
    }
}

// A keyframe inside a cluster that a long GOP forced open is a seek point too. A damaged one is
// none, and costs no later one its cue.
#[test]
fn every_undamaged_keyframe_of_a_long_gop_gets_a_cue() {
    let tracks = [make_video_track(), make_audio_track()];
    for damaged in [None, Some(1)] {
        let mut frames = frames_for(32.0, 10.43);
        let mut keys: Vec<u64> = Vec::new();
        for (n, key) in frames.iter_mut().filter(|f| f.0 == 0 && f.2).enumerate() {
            if Some(n) == damaged {
                key.1 += 3_600_000_000_000;
            } else {
                keys.push((key.1 / TIMESTAMP_SCALE_NS) as u64);
            }
        }
        assert_eq!(keys.len(), if damaged.is_some() { 3 } else { 4 });
        let (data, _) = mux_to_bytes(&tracks, &[], &frames);
        let cues = parse_cues(&data);
        assert!(cues.iter().all(|c| c.0 <= 320_000), "{cues:?}");
        for key in keys {
            let cued = cues.iter().any(|c| (c.0, c.1) == (key, 1));
            assert!(cued, "no cue at {key}: {cues:?}");
        }
    }
}

// Untrusted timestamps set the number of clusters: what is held for `finish()` is bounded.
#[test]
fn a_flood_of_clusters_is_held_in_bounded_memory() {
    let mut muxer = memory_muxer(&[make_audio_track()]);
    for i in 0..300_000i64 {
        muxer
            .write_frame(0, i * 3_000_000_000, true, &[1], None, None)
            .unwrap();
    }
    assert!(muxer.cues.len() <= 1 << 18, "{} cues", muxer.cues.len());
    // Thinned, not cut: every second one of the first 2^18 is still there.
    let early = (muxer.cues.iter()).filter(|c| c.timestamp_ticks < (1 << 18) * 30_000);
    assert_eq!(early.count(), 1 << 17);
    let held = muxer.cluster_sizes.len();
    assert!(held <= 1 << 16, "{held} cluster sizes");
    assert_eq!(muxer.pos, muxer.writer.position());
    muxer.finish().unwrap();
}

#[test]
fn a_flood_of_open_ended_subtitles_is_held_in_bounded_memory() {
    let mut muxer = memory_muxer(&[make_video_track(), make_subtitle_track()]);
    muxer.write_frame(0, 0, true, &[0xAA], None, None).unwrap();
    for i in 1..=70_000i64 {
        muxer
            .write_frame(1, i * 1_000_000, true, &[0x16, 0xAA], None, None)
            .unwrap();
    }
    let held = muxer.subtitle_ends.len();
    assert!(held <= 1 << 16, "{held} subtitle ends");
    assert_eq!(muxer.pos, muxer.writer.position());
    muxer.finish().unwrap();
}

fn seam_clip(id: &str, secs: (u32, u32), feed_span: Option<(u64, u64)>) -> titles::Clip {
    titles::Clip {
        feed_span,
        ..parts::clip(id, secs.0 * 45_000, secs.1 * 45_000)
    }
}

// A one-track mux under `clips` of keyframes `(PTS in ms, source byte)`.
fn seam_mux(
    track: MkvTrack,
    clips: &[titles::Clip],
    frames: impl IntoIterator<Item = (i64, Option<u64>)>,
) -> io::Result<Vec<u8>> {
    finish_written(&[track], |m| {
        m.set_clips(clips);
        for (ms, src) in frames {
            m.write_frame_at(0, ms * 1_000_000, true, &[1; 16], None, None, src, None)
                .unwrap();
        }
    })
}

// A keyframe for `seam_mux` at `secs`, from no known byte.
fn at_secs(secs: i64) -> (i64, Option<u64>) {
    (secs * 1000, None)
}

// The IN mark trims the pictures ahead of the first usable keyframe: time 0 is still the
// clip's IN, and the sound from there on is kept.
#[test]
fn audio_between_the_in_mark_and_the_first_keyframe_keeps_its_time() {
    let data = finish_written(&[make_video_track(), make_audio_track()], |m| {
        m.set_clips(&[seam_clip("00000", (100, 200), None)]);
        for (track, ms, key) in [
            (0, 99_500, true),
            (0, 100_100, false),
            (1, 100_000, true),
            (1, 100_200, true),
            (0, 100_500, true),
            (1, 100_400, true),
            (1, 100_600, true),
        ] {
            m.write_frame(track, ms * 1_000_000, key, &[0x01; 16], None, None)
                .unwrap();
        }
    })
    .unwrap();
    assert_eq!(block_ticks(&data), [5000, 0, 2000, 4000, 6000]);
}

// The caller measured the lead of a keyframe that the marks then left out.
#[test]
fn the_lead_of_a_keyframe_outside_the_marks_does_not_move_the_file() {
    let data = finish_written(&[make_video_track()], |m| {
        m.set_clips(&[seam_clip("1", (100, 200), None)]);
        m.set_origin_lead_ns(800_000_000_000, 0);
        for secs in [900, 100, 101] {
            m.write_frame(0, secs * 1_000_000_000, true, &[1; 16], None, None)
                .unwrap();
        }
    });
    assert_eq!(block_ticks(&data.unwrap()), [0, 10_000]);
}

// A leading B picture before the IN mark comes while the kept keyframe waits for its DTS: the
// lead of the sound ahead of that keyframe still holds.
#[test]
fn a_picture_dropped_behind_the_first_keyframe_moves_nothing() {
    use packetizer::codec::coding::{CodingType, PictureInfo};
    let coded = |kind| Some(PictureInfo::coding_type_only(kind));
    let mux = |leading: bool| {
        let data = finish_written(&[vc1_track(), make_audio_track()], |m| {
            m.set_clips(&[seam_clip("1", (100, 200), None)]);
            m.set_origin_lead_ns(37_000_000, 0);
            for (track, ms, coding, data) in [
                (0, 100_042, coded(CodingType::I), vc1_pic(VC1_I)),
                (1, 100_005, None, vec![1; 16]),
                (0, 99_990, coded(CodingType::B), vc1_pic(VC1_B)),
                (0, 100_167, coded(CodingType::P), vc1_pic(VC1_P)),
                (0, 100_292, coded(CodingType::P), vc1_pic(VC1_P)),
            ] {
                if leading || ms > 100_000 {
                    let key = track == 1 || ms == 100_042;
                    let ns = ms * 1_000_000;
                    m.write_frame_at_with_padding(
                        track, ns, key, &data, None, None, None, coding, 0,
                    )
                    .unwrap();
                }
            }
        });
        block_ticks(&data.unwrap())
    };
    assert_eq!(mux(true), mux(false));
}

// The opening of the title is missing: time 0 stays the clip's IN, as the chapters have it.
#[test]
fn a_lost_opening_keeps_the_clip_in_as_time_zero() {
    for (times, want) in [
        ([120_000, 121_000], [200_000, 210_000]),
        ([100_020, 101_020], [0, 10_000]),
    ] {
        for track in [make_video_track(), make_audio_track()] {
            let kind = track.track_type;
            let clip = seam_clip("1", (100, 400), None);
            let data = seam_mux(track, &[clip], times.map(|ms| (ms, None))).unwrap();
            assert_eq!(block_ticks(&data), want, "track type {kind}");
        }
    }
}

// The feed holds whole clip files, so marks on a small part of one drop more than they keep.
#[test]
fn a_clip_shown_for_under_half_of_its_file_is_written() {
    let one = [seam_clip("1", (100, 130), None)];
    let all = || (0..=200).map(at_secs);
    seam_mux(make_video_track(), &one, all()).expect("one clip");
    seam_mux(make_audio_track(), &one, all()).expect("audio alone");
    let gap = (0..=200i64).filter(|s| !(111..=119).contains(s));
    seam_mux(make_video_track(), &one, gap.map(at_secs)).expect("a gap inside the marks");

    let first = seam_clip("1", (30, 60), Some((0, 1000)));
    let second = seam_clip("2", (30, 60), Some((1000, 2000)));
    let file = |base: u64| (0..100i64).map(move |s| (s * 1000, Some(base + 10 * s as u64)));
    let both = || file(0).chain(file(1000));
    let two = [first.clone(), second.clone()];
    seam_mux(make_video_track(), &two, both()).expect("two clips");
    let again = [first.clone(), second, first];
    seam_mux(make_video_track(), &again, both()).expect("a repeated clip");
}

// Marks on another clock than the frames keep one end, or a few strays, of what they select.
#[test]
fn marks_on_another_clock_are_still_refused() {
    let refused = |clips: &[titles::Clip], times: Vec<i64>| {
        let frames = times.into_iter().map(at_secs);
        let e = seam_mux(make_video_track(), clips, frames).expect_err("refused");
        assert!(is_most_dropped(&e), "{e}");
    };
    let one = [seam_clip("1", (100, 130), None)];
    refused(&one, (0..=115).collect());
    refused(&one, (0..=90).chain([101, 129]).collect());
    // Several clips that marks alone place: a frame may sit in the wrong one.
    let two = [
        seam_clip("1", (0, 1000), None),
        seam_clip("2", (1000, 2000), None),
    ];
    refused(&two, (0..3000).chain(0..3000).collect());
}

// A one-clip plan drops a picture whose time is damaged as if the marks excluded it.
#[test]
fn a_damaged_far_timestamp_is_not_reported_as_a_trim() {
    let (made, events) = crate::testlog::capture(|| {
        finish_written(&[make_video_track()], |m| {
            m.set_clips(&[seam_clip("1", (0, 100), Some((0, 1_000_000)))]);
            for i in 0..250i64 {
                let far = if i == 126 { 3_600_000_000_000 } else { 0 };
                let pts = i * 40_000_000 + far;
                let src = Some(i as u64 * 100);
                m.write_frame_at(0, pts, i % 12 == 0, &[1; 16], None, None, src, None)
                    .unwrap();
            }
        })
    });
    made.expect("finishes");
    assert_eq!(
        warnings_saying(&events, "damaged timestamp"),
        1,
        "{events:?}"
    );
}

// A mux of `(track, PTS in ms)` keyframes.
fn sound_mux(tracks: &[MkvTrack], frames: &[(usize, i64)]) -> Vec<u8> {
    finish_written(tracks, |m| {
        for &(track, ms) in frames {
            m.write_frame(track, ms * 1_000_000, true, &[1; 8], None, None)
                .unwrap();
        }
    })
    .expect("finishes")
}

// Without video no track may hold back the sound by starting late or staying silent.
#[test]
fn sound_is_kept_when_another_track_starts_late() {
    let of_track = |data: &[u8], n: u64| {
        let blocks = all_simple_block_tracks(data);
        blocks.iter().filter(|&&t| t == n).count()
    };
    let mut cue_late: Vec<(usize, i64)> = (0..=12).map(|s| (1, s * 1000)).collect();
    cue_late.insert(11, (0, 10_000));
    let data = sound_mux(&[make_subtitle_track(), make_audio_track()], &cue_late);
    assert_eq!(of_track(&data, 2), 13, "a subtitle ahead of the sound");

    let audio = [make_audio_track(), make_audio_track()];
    let silent_first: Vec<(usize, i64)> = (0..5).map(|s| (1, s * 1000)).collect();
    let data = sound_mux(&audio, &silent_first);
    assert_eq!(of_track(&data, 2), 5, "the first track is silent");

    let late_first: Vec<(usize, i64)> = (0..10)
        .flat_map(|s| std::iter::once((1, s * 1000)).chain((s >= 5).then_some((0, s * 1000))))
        .collect();
    let data = sound_mux(&audio, &late_first);
    assert_eq!((of_track(&data, 1), of_track(&data, 2)), (5, 10));
    assert_eq!(block_ticks(&data).first(), Some(&0));
}

// Without video, subtitles are written although a sound track that never speaks is there.
#[test]
fn subtitles_beside_a_silent_sound_track_are_written() {
    let tracks = [make_subtitle_track(), make_audio_track()];
    let data = sound_mux(&tracks, &[(0, 0), (0, 5_000)]);
    assert_eq!(all_block_groups(&data).len(), 2);

    let data = sound_mux(&tracks, &[(0, 0), (0, 5_000), (1, 10_000)]);
    assert_eq!(block_ticks(&data), [100_000], "the sound");
    let cues = all_block_groups(&data);
    assert_eq!(cues.len(), 2);
    let clusters = find_clusters(&data);
    let starts: Vec<i64> = (clusters.iter().zip(&cues))
        .map(|(cluster, cue)| cluster.2 as i64 + i64::from(cue.rel_ts))
        .collect();
    assert_eq!(starts, [0, 50_000]);
}

// The block times, in ticks, of one AC-3 track written at `times_ms`.
fn sound_block_ticks(times_ms: &[i64]) -> Vec<i64> {
    sound_blocks_at(times_ms.iter().map(|ms| ms * 1_000_000))
}

fn sound_blocks_at(times_ns: impl Iterator<Item = i64>) -> Vec<i64> {
    let data = finish_written(&[make_audio_track()], |m| {
        for ns in times_ns {
            m.write_frame(0, ns, true, &[1; 8], None, None).unwrap();
        }
    });
    block_ticks(&data.expect("finishes"))
}

// A clean TrueHD track whose clock steps back: every block is later than the one before, and the
// sound is at its own time again behind them.
#[test]
fn truehd_blocks_rise_where_the_clock_steps_back() {
    use packetizer::test_util::{TRUEHD_EARLY_TIMES, truehd_frames};
    let frames = truehd_frames(0, &TRUEHD_EARLY_TIMES);
    let at = sound_blocks_at(frames.iter().map(|f| f.pts));
    assert_eq!(at.len(), 8);
    assert!(at.windows(2).all(|w| w[1] > w[0]), "{at:?}");
    assert_eq!(at[7] - at[0], 50, "{at:?}");
}

// Without video the sound itself must open a new epoch where the clock restarts.
#[test]
fn sound_alone_goes_on_past_a_clock_reset() {
    let at = sound_block_ticks(&[9_600_000, 9_601_000, 1_000, 2_000]);
    assert_eq!(at.len(), 4);
    assert_rising(&at);
    assert!(at[3] >= 20_000, "{at:?}");
}

#[test]
fn one_damaged_sound_time_does_not_shift_the_rest() {
    let at = sound_block_ticks(&[0, 32, 5_000_000, 96, 128]);
    assert_eq!(at[at.len() - 2..], [960, 1280], "near the start: {at:?}");

    let mut times: Vec<i64> = (0..=20).map(|s| s * 1000).collect();
    times.extend([3_000, 20_500, 21_500]);
    let at = sound_block_ticks(&times);
    assert_eq!(at[at.len() - 2..], [205_000, 215_000], "{at:?}");
}

// A BlockGroup without a ReferenceBlock says the frame decodes alone. A subtitle always does.
#[test]
fn a_dependent_sound_unit_in_a_block_group_is_no_entry_point() {
    let tracks = [
        make_video_track(),
        make_audio_track(),
        pgs_subtitle_track(0x1200, false),
    ];
    let data = finish_written(&tracks, |m| {
        for (track, pts, key, duration) in [
            (0, 0, true, None),
            (1, 0, true, Some(833_333)),
            (1, 1_000_000, false, Some(833_333)),
            (2, 1_000_000, false, Some(1_000_000_000)),
        ] {
            m.write_frame(track, pts, key, &[0x80, 0, 0], duration, None)
                .unwrap();
        }
    })
    .unwrap();
    let references: Vec<_> = all_block_groups(&data)
        .iter()
        .map(|g| (g.track, g.reference))
        .collect();
    assert_eq!(references, [(2, None), (2, Some(0)), (3, None)]);
}
