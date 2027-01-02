//! `mpg://` sink tests (mpg-output-design v5 §7): synthetic DVD-like titles through the
//! sink, then an independent parse and P-STD replay, ES and PTS round trips, and a read
//! back through the crate's own program stream demuxer.

use super::replay::{self, Aus, Key, Parsed};
use super::*;
use crate::test_util::*;
use packetizer::codec::CodecParser;
use packetizer::decode_ts::test_es;
use packetizer::test_util::{pes_frame, pes_packet};
use std::collections::BTreeMap;
use titles::test_util::{clip, subtitle_stream};
use titles::{AudioChannels, ColorSpace, Resolution};

struct Run {
    out: Vec<u8>,
    counters: MpgCounters,
    parsed: Parsed,
}

fn run(fx: &Fx) -> Run {
    let mut sink = MpgSink::create(Vec::new(), &fx.title).expect("create");
    for f in &fx.frames {
        sink.write(f).expect("write");
    }
    sink.finish().expect("finish");
    let counters = sink.counters();
    let out = sink.into_writer();
    let parsed = replay::parse(&out).expect("parses as 2048-byte packs");
    Run {
        out,
        counters,
        parsed,
    }
}

fn es_of(p: &Parsed, key: Key) -> Vec<u8> {
    p.pes
        .iter()
        .filter(|x| x.key == key)
        .flat_map(|x| x.es.iter().copied())
        .collect()
}

// The replay finds exactly what the sink counted (design §7).
fn assert_replays(r: &Run, fx: &Fx) {
    let found = replay::replay(&r.parsed, &fx.aus).unwrap_or_else(|e| panic!("replay: {e}"));
    assert_eq!(
        (found.late_aus, found.pts_gaps),
        (r.counters.pstd.late_aus, r.counters.pstd.pts_gaps),
        "replayed {found:?} vs counted {:?}",
        r.counters
    );
}

// B1: an empty frame (a Matroska empty Block) is no AU: it never wedges its stream, and
// every frame after it is written.
#[test]
fn an_empty_frame_never_wedges_its_stream() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    // An empty AC-3 frame, and an empty video frame after the first keyframe.
    for (track, key) in [(3, true), (0, false)] {
        let at = fx
            .frames
            .iter()
            .position(|f| f.track == track && f.keyframe == key)
            .unwrap();
        let mut e = fx.frames[at].clone();
        e.data.clear();
        fx.frames.insert(at + 1, e);
    }
    let r = run(&fx);
    for (track, key) in [(0usize, (0xE0u8, None)), (3, (0xBD, Some(0x80u8)))] {
        let want: Vec<u8> = fx.input[&track]
            .iter()
            .flat_map(|f| f.1.iter().copied())
            .collect();
        assert_eq!(es_of(&r.parsed, key).len(), want.len(), "{key:?} ES bytes");
    }
    assert_replays(&r, &fx);
}

// B1: user data ahead of the picture start code puts the commencement byte past any PES of
// a fresh pack; the AU is still written, its PTS in the PES that holds the picture start.
#[test]
fn a_picture_start_past_one_pack_is_written() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    for f in fx.frames.iter_mut().filter(|f| f.track == 0 && f.keyframe) {
        let at = replay::picture_start(&f.data);
        let mut user = vec![0, 0, 1, 0xB2];
        user.resize(3_000, 0x5A);
        f.data.splice(at..at, user);
    }
    let fx = rebuild_aus(fx);
    let r = run(&fx);
    let want: Vec<u8> = fx.input[&0]
        .iter()
        .flat_map(|f| f.1.iter().copied())
        .collect();
    assert_eq!(es_of(&r.parsed, (0xE0, None)), want, "video ES bytes");
    assert_replays(&r, &fx);
}

// Design §2.3 pack fill: 1-5 spare bytes go as PES-header stuffing on the last PES (MS-13
// "No more than 32 stuffing bytes"), never pack stuffing: a stuffed pack header moves byte
// 0x14 off the first PES's flags, where CSS scrambling detection reads a VOB pack.
#[test]
fn no_pack_header_carries_stuffing() {
    for o in [
        Opts::default(),
        Opts {
            spu_tracks: 12,
            ..Opts::default()
        },
        Opts {
            i_size: 180_000,
            ..Opts::default()
        },
    ] {
        let fx = fixture(&o);
        let r = run(&fx);
        assert_replays(&r, &fx);
        for pk in r.out.as_chunks::<{ pack::PACK_BYTES }>().0 {
            assert_eq!(pk[13] & 7, 0, "pack_stuffing_length");
            assert!(
                !css::is_scrambled_pack(pk),
                "a clear pack reads as scrambled"
            );
        }
    }
}

#[test]
fn a_dvd_like_title_replays_clean_with_nothing_counted() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    assert_replays(&r, &fx);
    assert_eq!(
        r.counters,
        MpgCounters::default(),
        "a clean title counts nothing"
    );
}

// Design §2.4 (MPG3-7): an AU larger than its buffer takes the late path rather than
// deadlocking; it is counted in pstd_late_aus, and the replay allows exactly that count.
#[test]
fn an_au_larger_than_its_buffer_is_counted_late() {
    let fx = fixture(&Opts {
        i_size: 300_000,
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let r = run(&fx);
    assert_replays(&r, &fx);
    assert!(r.counters.pstd.late_aus >= 15, "{:?}", r.counters);
}

// J16/§2.3: ES bytes kept, PTS exact modulo one integer-tick origin.
#[test]
fn es_bytes_and_pts_round_trip_exactly() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    let keys: [(usize, Key); 6] = [
        (0, (0xE0, None)),
        (1, (0xC0, None)),
        (2, (0xD0, None)),
        (3, (0xBD, Some(0x80))),
        (4, (0xBD, Some(0x88))),
        (7, (0xBD, Some(0x20))),
    ];
    let mut offset = None;
    for (track, key) in keys {
        let want: Vec<u8> = fx.input[&track]
            .iter()
            .flat_map(|f| f.1.iter().copied())
            .collect();
        assert_eq!(es_of(&r.parsed, key), want, "{key:?} ES bytes");
        let pts: Vec<u64> = r
            .parsed
            .pes
            .iter()
            .filter(|x| x.key == key)
            .filter_map(|x| x.pts)
            .collect();
        let mut inp: Vec<i64> = fx.input[&track].iter().map(|f| ns_to_ticks(f.0)).collect();
        if track == 0 {
            // Video PTS arrive in decode order, as written.
            assert_eq!(pts.len(), inp.len());
        }
        inp.truncate(pts.len());
        for (o, i) in pts.iter().zip(&inp) {
            let d = *o as i64 - i;
            assert_eq!(
                *offset.get_or_insert(d),
                d,
                "{key:?}: one constant tick offset"
            );
        }
    }
    // LPCM: the DVD re-pack decodes back to the IR exactly (G8).
    for (track, sub) in [(5usize, 0xA0u8), (6, 0xA1)] {
        let mut parser = packetizer::codec::lpcm::LpcmParser::new_dvd();
        let mut ir = Vec::new();
        for x in r.parsed.pes.iter().filter(|x| x.key == (0xBD, Some(sub))) {
            let mut data = x.sub_hdr[4..7].to_vec();
            data.extend_from_slice(&x.es);
            let pes = pes_packet(0, x.pts.map(|p| p as i64), data);
            for f in parser.parse(&pes) {
                ir.extend(f.data);
            }
        }
        let want: Vec<u8> = fx.input[&track]
            .iter()
            .flat_map(|f| f.1.iter().copied())
            .collect();
        assert_eq!(ir, native_depth(want), "LPCM {sub:#x} round trip");
    }
}

// MS-19 §2.7.5 guard: "A decoding_timestamp (DTS) shall appear … if and only if … the
// decoding time differs from the presentation time." IBBP: I and P carry DTS, B PTS only.
#[test]
fn dts_appears_iff_it_differs_from_the_pts() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    let video: Vec<&replay::Pes> = r
        .parsed
        .pes
        .iter()
        .filter(|x| x.key.0 == 0xE0 && x.pts.is_some())
        .collect();
    for (k, x) in video.iter().enumerate() {
        let coding = [1, 2, 3, 3, 2, 3, 3, 2, 3, 3][k % 10];
        assert_eq!(
            x.dts.is_some(),
            coding != 3,
            "picture {k} (coding type {coding})"
        );
    }
    for x in r.parsed.pes.iter().filter(|x| x.key.0 != 0xE0) {
        assert!(x.dts.is_none(), "audio and subpictures decode at their PTS");
    }
}

// MS-20 §2.7.6 guard: "corresponding decoding/presentation units in the two layers shall have
// identical PTS values"; MPG4-7: each extension frame is exactly one whole PES.
#[test]
fn the_extension_shares_its_base_pts_one_frame_per_pes() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    let base: Vec<u64> = r
        .parsed
        .pes
        .iter()
        .filter(|x| x.key.0 == 0xC0)
        .filter_map(|x| x.pts)
        .collect();
    let ext: Vec<&replay::Pes> = r.parsed.pes.iter().filter(|x| x.key.0 == 0xD0).collect();
    assert_eq!(ext.len(), fx.input[&2].len(), "one PES per extension frame");
    for (x, b) in ext.iter().zip(&base) {
        assert_eq!(x.pts, Some(*b));
        assert_eq!(x.es.len(), 256);
    }
}

// MPG4-6: "each LPCM PES carries whole sample groups".
#[test]
fn every_lpcm_pes_holds_whole_sample_groups() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    for (sub, bits) in [(0xA0u8, 16u8), (0xA1, 24)] {
        let unit = super::pstd::lpcm_unit_for_test(2, bits);
        for x in r.parsed.pes.iter().filter(|x| x.key == (0xBD, Some(sub))) {
            assert_eq!(x.es.len() % unit, 0, "LPCM {sub:#x}: {} B", x.es.len());
            assert_eq!(
                x.sub_hdr[5] >> 6,
                (bits - 16) / 4,
                "quantization in the header"
            );
        }
    }
}

// MS-22/MS-23/MS-24 and design §2.2: the map's entries, the FMKV table and palette.
#[test]
fn the_stream_map_describes_every_stream() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    let m = &r.parsed.psms[0].1;
    let info_len = usize::from(u16::from_be_bytes([m[8], m[9]]));
    let info = &m[10..10 + info_len];
    let es_at = 10 + info_len + 2;
    let mut entries = Vec::new();
    let mut i = es_at;
    while i < m.len() - 4 {
        let n = usize::from(u16::from_be_bytes([m[i + 2], m[i + 3]]));
        entries.push((m[i], m[i + 1], m[i + 4..i + 4 + n].to_vec()));
        i += 4 + n;
    }
    assert_eq!(entries[0], (0x02, 0xE0, vec![]));
    assert_eq!(
        entries[1].0, 0x04,
        "a base with its extension is 13818-3 audio"
    );
    assert_eq!(entries[1].1, 0xC0);
    assert_eq!(&entries[1].2[..6], &[10, 4, b'e', b'n', b'g', 0]);
    assert_eq!(
        &entries[1].2[6..],
        &pack::hierarchy_descriptor(pack::HIERARCHY_BASE, 0, 0)
    );
    assert_eq!(
        entries[2],
        (
            0x04,
            0xD0,
            pack::hierarchy_descriptor(pack::HIERARCHY_EXTENSION, 1, 0).to_vec()
        )
    );
    assert_eq!(entries[3], (0x06, 0xBD, vec![]));
    assert_eq!(entries.len(), 4);
    assert_eq!(info[0], pack::FMKV_TAG);
    let rows = &info[8..2 + usize::from(info[1])];
    let table: Vec<(u8, [u8; 3], u8)> = rows
        .chunks(5)
        .map(|r| (r[0], [r[1], r[2], r[3]], r[4]))
        .collect();
    assert_eq!(
        table,
        vec![
            (0x80, *b"fra", 0),
            (0x88, *b"deu", 0),
            (0xA0, *b"spa", 0),
            (0xA1, *b"ita", 0),
            (0x20, *b"eng", 1)
        ]
    );
    let pal = &info[2 + usize::from(info[1])..];
    assert_eq!(pal[0], pack::FMKV_TAG);
    assert_eq!(pal[7], pack::FMKV_PALETTE);
    assert_eq!(pal.len(), 2 + 6 + 48);
}

// Design §0: "No carriable video → an error"; J24: H.264 is not carriable yet.
#[test]
fn no_carriable_video_is_an_error() {
    let mut fx = fixture(&Opts::default());
    let e = MpgSink::create(
        Vec::new(),
        &DiscTitle {
            streams: fx.title.streams[1..].to_vec(),
            ..DiscTitle::empty()
        },
    )
    .err()
    .expect("audio only");
    assert_eq!(
        e.downcast::<crate::Error>().unwrap(),
        crate::Error::NoVideoTrack
    );
    if let DiscStream::Video(v) = &mut fx.title.streams[0] {
        v.codec = Codec::H264;
    }
    let e = MpgSink::create(Vec::new(), &fx.title)
        .err()
        .expect("H.264 only");
    assert_eq!(
        e.downcast::<crate::Error>().unwrap(),
        crate::Error::NoVideoTrack
    );
}

// MS-17 §2.7.1 guard: a damage gap over 0.7 s is bridged by padding packs; the PTS gap
// itself is the content's, counted (MPG2-11).
#[test]
fn a_damage_gap_is_bridged_with_padding_packs() {
    let fx = fixture(&Opts {
        gap: Some((2_000, 2_000)),
        lpcm: false,
        ..Opts::default()
    });
    // Audio keeps flowing through the gap here, so blank the audio too for a real silence.
    let fx = Fx {
        frames: fx
            .frames
            .into_iter()
            .filter(|f| !(f.pts > 2_100 * MS && f.pts < 3_900 * MS))
            .collect(),
        ..fx
    };
    let fx = rebuild_aus(fx);
    let r = run(&fx);
    assert_replays(&r, &fx);
    assert!(r.counters.pstd.padding_packs > 0, "{:?}", r.counters);
    assert!(r.counters.pstd.pts_gaps > 0);
}

// Recompute the fixture's AU tables after frames were filtered out.
fn rebuild_aus(mut fx: Fx) -> Fx {
    let mut aus: Aus = BTreeMap::new();
    let mut input: BTreeMap<usize, Vec<(i64, Vec<u8>)>> = BTreeMap::new();
    for f in &fx.frames {
        input
            .entry(f.track)
            .or_default()
            .push((f.pts, f.data.clone()));
        let key = match f.track {
            0 => Some(((0xE0, None), replay::picture_start(&f.data))),
            1 => Some(((0xC0, None), 0)),
            2 => Some(((0xD0, None), 0)),
            3 => Some(((0xBD, Some(0x80)), 0)),
            4 => Some(((0xBD, Some(0x88)), 0)),
            t if matches!(fx.title.streams[t], DiscStream::Subtitle(_)) => {
                let DiscStream::Subtitle(s) = &fx.title.streams[t] else {
                    unreachable!()
                };
                Some(((0xBD, Some(s.pid as u8)), 0))
            }
            _ => None,
        };
        if let Some((k, mark)) = key {
            aus.entry(k).or_default().push((f.data.len(), mark));
        }
    }
    fx.aus = aus;
    fx.input = input;
    fx
}

// Design §2.3 (MPG3-8): the origin is the lowest first timestamp over ALL tracks; audio 2 s
// ahead of video maps to 1.5 s and the video keeps its offset.
#[test]
fn audio_leading_video_sets_the_origin() {
    let fx = fixture(&Opts {
        audio_lead_ms: 2_000,
        ..Opts::default()
    });
    let r = run(&fx);
    assert_replays(&r, &fx);
    let first_audio = r
        .parsed
        .pes
        .iter()
        .find(|x| x.key.0 == 0xC0)
        .and_then(|x| x.pts);
    assert_eq!(first_audio, Some(ORIGIN_TICKS as u64));
    let first_video = r
        .parsed
        .pes
        .iter()
        .find(|x| x.key.0 == 0xE0)
        .and_then(|x| x.pts);
    assert_eq!(first_video, Some(ORIGIN_TICKS as u64 + 2 * 90_000));
}

// Design §2.4 (MPG2-6d): many subpictures with coincident PTS share the one 0xBD buffer.
#[test]
fn many_subpicture_streams_share_the_private_buffer() {
    let fx = fixture(&Opts {
        spu_tracks: 12,
        ..Opts::default()
    });
    let r = run(&fx);
    assert_replays(&r, &fx);
}

// A high-rate burst: 250 KB I pictures raise the per-pack rate, never the delay past 1 s.
#[test]
fn a_high_rate_burst_raises_the_pack_rate() {
    let fx = fixture(&Opts {
        i_size: 180_000,
        ..Opts::default()
    });
    let r = run(&fx);
    assert_replays(&r, &fx);
    assert!(
        r.parsed.packs.iter().any(|p| p.rate > R0_SD),
        "the rate rose above R0"
    );
}

// The crate's own demuxer reads the output back, stream for stream.
#[test]
fn the_ps_demuxer_reads_the_output_back() {
    let fx = fixture(&Opts::default());
    let r = run(&fx);
    let mut d = crate::ps::PsDemuxer::new();
    let mut got: BTreeMap<(u8, Option<u8>), Vec<u8>> = BTreeMap::new();
    for p in d.feed(&r.out).into_iter().chain(d.flush()) {
        got.entry((p.stream_id, p.sub_stream_id))
            .or_default()
            .extend(p.data);
    }
    for (track, key) in [
        (0usize, (0xE0u8, None)),
        (1, (0xC0, None)),
        (2, (0xD0, None)),
        (3, (0xBD, Some(0x80u8))),
        (7, (0xBD, Some(0x20))),
    ] {
        let want: Vec<u8> = fx.input[&track]
            .iter()
            .flat_map(|f| f.1.iter().copied())
            .collect();
        assert_eq!(got.get(&key), Some(&want), "{key:?}");
    }
}

// Design §2.3 EOF: "A short input with ≤ R units is written, not failed."
#[test]
fn a_short_input_is_written_and_nothing_is_an_error() {
    let fx = fixture(&Opts::default());
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    sink.write(&fx.frames.iter().find(|f| f.track == 0).unwrap().clone())
        .unwrap();
    sink.finish().unwrap();
    let out = sink.mux.take().unwrap().into_writer();
    let p = replay::parse(&out).unwrap();
    assert_eq!(
        p.pes
            .iter()
            .filter(|x| x.key.0 == 0xE0 && x.pts.is_some())
            .count(),
        1
    );
    let mut empty = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let e = empty.finish().unwrap_err();
    assert_eq!(e.downcast::<crate::Error>().unwrap(), crate::Error::Empty);
}

// Video before the first keyframe is dropped (nothing decodes without it), as tsmux does.
#[test]
fn video_before_the_first_keyframe_is_dropped() {
    let fx = fixture(&Opts::default());
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let mut p = fx
        .frames
        .iter()
        .find(|f| f.track == 0 && !f.keyframe)
        .unwrap()
        .clone();
    p.pts = 0;
    sink.write(&p).unwrap();
    for f in &fx.frames {
        sink.write(f).unwrap();
    }
    let (finished, events) = crate::testlog::capture(|| sink.finish());
    finished.unwrap();
    let dropped: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .filter(|e| e.message().contains("before the first keyframe"))
        .map(|e| e.field("dropped"))
        .collect();
    assert_eq!(dropped, [Some("1")]);
    let out = sink.mux.take().unwrap().into_writer();
    let parsed = replay::parse(&out).unwrap();
    let want: Vec<u8> = fx.input[&0]
        .iter()
        .flat_map(|f| f.1.iter().copied())
        .collect();
    assert_eq!(es_of(&parsed, (0xE0, None)), want);
}

// A Matroska-style source keeps the sequence header in codec_private: it is put back ahead
// of the first picture.
#[test]
fn a_sequence_header_from_codec_private_is_restored() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let seq = seq_header(720, 576, 3, 112, false);
    fx.title.codec_privates[0] = Some(seq.clone());
    for f in fx.frames.iter_mut().filter(|f| f.track == 0 && f.keyframe) {
        let at = replay::picture_start(&f.data);
        f.data.drain(..at);
    }
    let r = run(&fx);
    let video = es_of(&r.parsed, (0xE0, None));
    assert!(video.starts_with(&seq));
}

// `write_owned` moves each frame's payload instead of cloning it: the program stream is
// byte-identical to `write`, with LPCM, subpictures, a codec_private sequence header
// and empty frames all in play.
#[test]
fn write_owned_is_byte_identical_to_write() {
    let mut fx = fixture(&Opts {
        audio_lead_ms: 200,
        ..Opts::default()
    });
    let seq = seq_header(720, 576, 3, 112, false);
    fx.title.codec_privates[0] = Some(seq);
    for f in fx.frames.iter_mut().filter(|f| f.track == 0 && f.keyframe) {
        let at = replay::picture_start(&f.data);
        f.data.drain(..at);
    }
    let at = fx.frames.iter().position(|f| f.track == 0).unwrap();
    let mut empty = fx.frames[at].clone();
    empty.data.clear();
    fx.frames.insert(at + 1, empty);
    let borrowed = run(&fx).out;
    let mut sink = MpgSink::create(Vec::new(), &fx.title).expect("create");
    for f in fx.frames.iter().cloned() {
        sink.write_owned(f).expect("write_owned");
    }
    sink.finish().expect("finish");
    let owned = sink.mux.take().expect("mux").into_writer();
    assert!(borrowed.len() > 100_000, "{} bytes", borrowed.len());
    assert!(owned == borrowed, "write_owned output differs from write");
}

// §7 unit: vbv_buffer_size and the palette line parse.
#[test]
fn vbv_and_palette_parse() {
    assert_eq!(
        vbv_bytes(&seq_header(720, 576, 3, 112, false)),
        Some(112 * 2048)
    );
    let p = titles::dvd_streams::format_palette(&[[0, 0x80, 0x80, 0x80]; 16], 720, 576);
    assert!(idx_palette(&p).is_some());
    assert_eq!(idx_palette(b"palette: 000000"), None);
}

// Design §2.3 (MPG4-1b) and MPG2-11: a slideshow DVD, I at 0 s and P at 5 s with audio between.
// The hold cap releases, the P gets DTS_last + 1 (no duplicate), both counted; the replay
// allows exactly the counted AUs.
#[test]
fn a_slideshow_is_counted_not_refused() {
    let base = fixture(&Opts {
        secs: 6,
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut frames: Vec<Frame> = base
        .frames
        .iter()
        .filter(|f| f.track != 0)
        .cloned()
        .collect();
    let pic = |coding: u8, seq: bool| {
        let mut d = if seq {
            seq_header(720, 576, 3, 112, false)
        } else {
            Vec::new()
        };
        d.extend(test_es::mpeg2_pic(coding, 3));
        d.resize(20_000, 0x55);
        d
    };
    let v = |pts: i64, key: bool, data: Vec<u8>| pes_frame(0, pts, key, data);
    frames.push(v(VIDEO_START_NS, true, pic(1, true)));
    frames.push(v(VIDEO_START_NS + 5_000 * MS, false, pic(2, false)));
    frames.sort_by_key(|f| f.pts);
    let fx = rebuild_aus(Fx { frames, ..base });
    let r = run(&fx);
    assert_replays(&r, &fx);
    assert!(r.counters.pstd.pts_gaps >= 1, "{:?}", r.counters);
    // Design §2.3 "Cap: 1 s of IR timeline or 64 MiB": 5 s of audio behind the held I.
    assert_eq!(r.counters.dts.hold_overflow, 1, "{:?}", r.counters);
    let dts: Vec<Option<u64>> = r
        .parsed
        .pes
        .iter()
        .filter(|x| x.key.0 == 0xE0 && x.pts.is_some())
        .map(|x| x.dts)
        .collect();
    assert_eq!(dts.len(), 2);
}

// MPEG-1 video is carried as stream_type 0x01 (MS-22 "ISO/IEC 11172 Video"), the output
// always an MPEG-2 program stream (design §4, J6).
#[test]
fn mpeg1_video_is_stream_type_1() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    if let DiscStream::Video(v) = &mut fx.title.streams[0] {
        v.codec = Codec::Mpeg1;
    }
    let r = run(&fx);
    assert_replays(&r, &fx);
    let m = &r.parsed.psms[0].1;
    let info = usize::from(u16::from_be_bytes([m[8], m[9]]));
    assert_eq!(&m[12 + info..14 + info], &[0x01, 0xE0]);
}

// G8: the LPCM quantization is sticky and never mixes inside one PES (the PES header states
// one depth for its whole payload).
#[test]
fn an_lpcm_depth_rise_never_splits_a_pes() {
    let mut fx = fixture(&Opts::default());
    let half = fx.frames.len() / 2;
    for f in fx.frames.iter_mut().skip(half).filter(|f| f.track == 5) {
        for s in f.data.as_chunks_mut::<3>().0 {
            s[2] = 0x81;
        }
    }
    let fx = Fx {
        input: BTreeMap::new(),
        ..fx
    };
    let fx = rebuild_aus(fx);
    let r = run(&fx);
    assert_replays(&r, &fx);
    let bits: Vec<u8> = r
        .parsed
        .pes
        .iter()
        .filter(|x| x.key == (0xBD, Some(0xA0)))
        .map(|x| x.sub_hdr[5] >> 6)
        .collect();
    assert_eq!(bits.first(), Some(&0), "16-bit first");
    assert_eq!(bits.last(), Some(&2), "24-bit once needed");
    assert!(bits.windows(2).all(|w| w[0] <= w[1]), "never back down");
}

// G8 / §2.3: a 20/24-bit LPCM AU cut on a frame takes that frame's PTS less the carried
// samples' duration, so the output follows the source clock, not a running sample count.
#[test]
fn lpcm_pts_reanchor_on_every_frame() {
    let fx = fixture(&Opts {
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let out = sink.route[6].unwrap();
    // 477 sample frames stamped every 10 ms (480 frames): a source clock ahead of its samples.
    let data: Vec<u8> = (0..477 * 6).map(|i| (i as u8) | 1).collect();
    let mut checked = 0;
    for k in 0..400i64 {
        let rel = k * 900;
        let carried = (sink.lpcm[out].carry.len() / 6) as i64;
        for au in sink.lpcm_aus(out, rel, &data, false) {
            let want = rel - (carried * 90_000 + 24_000) / 48_000;
            assert!(
                (au.pts - want).abs() <= 1,
                "frame {k}: {} vs {want}",
                au.pts
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 400);
}

// Design §2.4 step 1 (MPG2-6c): a Matroska source whose audio lags its video in the
// interleave by 3 s is held until the audio catches up; nothing is late.
#[test]
fn a_lagging_audio_interleave_is_waited_for() {
    let base = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut frames = base.frames.clone();
    let key = |f: &Frame| {
        if f.track == 0 {
            f.pts
        } else {
            f.pts + 3_000 * MS
        }
    };
    frames.sort_by_key(key);
    let fx = rebuild_aus(Fx { frames, ..base });
    let r = run(&fx);
    assert_replays(&r, &fx);
    assert_eq!(r.counters.pstd.late_aus, 0, "{:?}", r.counters);
}

// Tracks the plan skips are dropped silently at write (the pre-mux note lists them); an
// extension whose base is not carried is reported once its packets arrive (J23).
#[test]
fn skipped_tracks_are_dropped_and_an_orphan_extension_is_reported() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    fx.title
        .streams
        .push(DiscStream::Subtitle(subtitle_stream(0x1200, Codec::Pgs)));
    fx.title.codec_privates.push(None);
    if let DiscStream::Audio(a) = &mut fx.title.streams[1] {
        a.codec = Codec::TrueHd; // the base is not carried, so neither is 0xD0
    }
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    for f in &fx.frames {
        sink.write(f).unwrap();
    }
    sink.write(&Frame {
        track: 5,
        ..fx.frames[0].clone()
    })
    .unwrap();
    sink.finish().unwrap();
    assert_eq!(sink.undelivered_streams(), vec![2]);
    let out = sink.mux.take().unwrap().into_writer();
    let p = replay::parse(&out).unwrap();
    assert!(p.pes.iter().all(|x| x.key.0 != 0xC0 && x.key.0 != 0xD0));
}

// J23: IFO coding mode 3 only declares the extension. One whose packets never arrive holds
// nothing back (no interleave cap, no warning) and is not described; one first seen after
// the origin window is left out and reported, as the map no longer can describe it.
#[test]
fn a_declared_only_extension_is_neither_waited_for_nor_described() {
    let base = fixture(&Opts {
        secs: 14,
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let fx = rebuild_aus(Fx {
        frames: base
            .frames
            .iter()
            .filter(|f| f.track != 2)
            .cloned()
            .collect(),
        ..base
    });
    let r = run(&fx);
    assert_eq!(
        r.counters,
        MpgCounters::default(),
        "a clean disc counts nothing"
    );
    assert_replays(&r, &fx);
    let m = &r.parsed.psms[0].1;
    let info = usize::from(u16::from_be_bytes([m[8], m[9]]));
    let es = &m[12 + info..m.len() - 4];
    assert!(
        !es.windows(2).any(|w| w == [0x04, 0xD0]),
        "0xD0 is not mapped"
    );
    assert_eq!(
        &es[4..6],
        &[0x03, 0xC0],
        "a base with no extension is 11172 audio"
    );
    let sh = &r.parsed.system_headers[0].1;
    assert!(sh[12..].chunks(3).all(|e| e[0] != 0xD0), "no 0xD0 bound");

    // First seen after the origin window: left out, and reported once its packets arrive.
    let late = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let frames: Vec<Frame> = late
        .frames
        .iter()
        .filter(|f| f.track != 2 || f.pts > VIDEO_START_NS + 3_000 * MS)
        .cloned()
        .collect();
    let mut sink = MpgSink::create(Vec::new(), &late.title).unwrap();
    for f in &frames {
        sink.write(f).unwrap();
    }
    sink.finish().unwrap();
    assert_eq!(sink.undelivered_streams(), vec![2]);
    let out = sink.mux.take().unwrap().into_writer();
    assert!(
        replay::parse(&out)
            .unwrap()
            .pes
            .iter()
            .all(|x| x.key.0 != 0xD0)
    );
}

// The replayer is not vacuous: tampered output fails it (design §7 "never more").
#[test]
fn the_replayer_rejects_tampered_streams() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let r = run(&fx);
    // MS-16: shrink the video bound in the system header (and first PES) to 16 KiB.
    let mut p = replay::parse(&r.out).unwrap();
    let sh = &mut p.system_headers[0].1;
    let at = sh[12..].chunks(3).position(|e| e[0] == 0xE0).unwrap() * 3 + 12;
    sh[at + 1] = 0xE0;
    sh[at + 2] = 16;
    p.pes.iter_mut().find(|x| x.key.0 == 0xE0).unwrap().pstd = Some((true, 16));
    assert!(
        replay::replay(&p, &fx.aus)
            .unwrap_err()
            .contains("overflows")
    );
    // MS-17: an SCR gap over 0.7 s.
    let mut p = replay::parse(&r.out).unwrap();
    let n = p.packs.len();
    for pack in p.packs.iter_mut().take(n).skip(n / 2) {
        pack.scr += super::pstd::MAX_SCR_GAP27 + 1;
    }
    assert!(replay::replay(&p, &fx.aus).unwrap_err().contains("SCR gap"));
    // MS-19: a DTS equal to its PTS.
    let mut p = replay::parse(&r.out).unwrap();
    let x = p.pes.iter_mut().find(|x| x.dts.is_some()).unwrap();
    x.dts = x.pts;
    assert!(replay::replay(&p, &fx.aus).unwrap_err().contains("DTS"));
    // MS-2: a pack header marker bit cleared.
    let mut out = r.out.clone();
    out[pack::PACK_BYTES + 4] &= !0x04;
    assert!(replay::parse(&out).unwrap_err().contains("marker"));
    // MS-10: a PTS marker bit cleared in the first video PES.
    let first = replay::parse(&r.out).unwrap();
    let v = first.pes.iter().find(|x| x.key.0 == 0xE0).unwrap();
    let at = r.out[..v.data_off]
        .windows(4)
        .rposition(|w| w == [0, 0, 1, 0xE0])
        .unwrap();
    let mut out = r.out.clone();
    out[at + 9 + 4] &= !0x01;
    assert!(replay::parse(&out).unwrap_err().contains("marker"));
}

// Design §4 step 3: without a map, 0xD0-0xD7 are classified by sync — `0x7FF` ext_syncword
// is an extension, `0xFFF` an ordinary MPEG audio stream (a foreign PS with audio at 0xD2).
#[test]
fn without_a_map_d0_streams_are_classified_by_sync() {
    let mut ps = Vec::new();
    let pack2 = [0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 0, 0, 3, 0xF8];
    let pes = |id: u8, data: &[u8]| {
        let mut p = vec![0, 0, 1, id, 0, 0, 0x80, 0x80, 5, 0x21, 0, 1, 0, 1];
        p.extend_from_slice(data);
        let len = (p.len() - 6) as u16;
        p[4..6].copy_from_slice(&len.to_be_bytes());
        p
    };
    ps.extend_from_slice(&pack2);
    let mut v = seq_header(720, 576, 3, 112, false);
    v.extend(test_es::mpeg2_pic(1, 3));
    ps.extend(pes(0xE0, &v));
    ps.extend(pes(0xC0, &[0xFF, 0xFD, 0xC4, 0x00, 0, 0]));
    ps.extend(pes(0xD0, &[0x7F, 0xF1, 0x23, 0x45]));
    ps.extend(pes(0xD2, &[0xFF, 0xFD, 0xC4, 0xC0, 0, 0]));
    let s = scan::scan_streams(&ps).unwrap();
    let ids: Vec<(u16, bool)> = s
        .iter()
        .filter_map(|x| match x {
            DiscStream::Audio(a) => Some((a.pid, a.is_mp2_extension())),
            _ => None,
        })
        .collect();
    assert_eq!(ids, vec![(0xC0, false), (0xD0, true), (0xD2, false)]);
    assert!(matches!(&s[3], DiscStream::Audio(a) if a.channels == AudioChannels::Mono));
}

// A pack of one MPEG-2 PES per `(stream_id, payload)`, PTS 90 000, for scan tests.
fn scan_pack(pes: &[(u8, Vec<u8>)], map: Option<&[u8]>) -> Vec<u8> {
    let mut ps = vec![0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 0, 0, 3, 0xF8];
    if let Some(m) = map {
        ps.extend_from_slice(m);
    }
    for (id, data) in pes {
        let mut p = vec![0, 0, 1, *id, 0, 0, 0x80, 0x80, 5, 0x21, 0, 1, 0, 1];
        p.extend_from_slice(data);
        let len = (p.len() - 6) as u16;
        p[4..6].copy_from_slice(&len.to_be_bytes());
        ps.extend(p);
    }
    ps
}

fn scan_video() -> Vec<u8> {
    let mut v = seq_header(720, 576, 3, 112, false);
    v.extend(test_es::mpeg2_pic(1, 3));
    v
}

// scan() carries the sequence header's aspect (code 2, 4:3) onto the video stream.
#[test]
fn scan_sets_the_video_display_aspect() {
    let ps = scan_pack(&[(0xE0, scan_video())], None);
    let s = scan::scan_streams(&ps).unwrap();
    assert!(
        matches!(&s[0], DiscStream::Video(v) if v.display_aspect == Some((4, 3))),
        "{:?}",
        s[0]
    );
}

// Design §4 step 3: without a map, a `0xD0-0xD7` packet that starts mid-frame is classified
// by the first sync word in its bytes, not by its first two bytes.
#[test]
fn sync_classification_finds_the_first_sync() {
    let ps = scan_pack(
        &[
            (0xE0, scan_video()),
            (0xC0, vec![0xFF, 0xFD, 0xC4, 0x00, 0, 0]),
            (0xD0, vec![0x12, 0x34, 0x00, 0x7F, 0xF1, 0x23, 0x45]),
        ],
        None,
    );
    let s = scan::scan_streams(&ps).unwrap();
    assert!(
        matches!(&s[2], DiscStream::Audio(a) if a.is_mp2_extension()),
        "{:?}",
        s[2]
    );
}

// MS-23 / design §4 step 3: the map pairs an extension with its base by
// hierarchy_embedded_layer_index, wherever the base sits in the map.
#[test]
fn the_map_pairs_an_extension_by_its_embedded_layer_index() {
    let e = [
        pack::PsmEntry {
            stream_type: 0x02,
            stream_id: 0xE0,
            descriptors: vec![],
        },
        pack::PsmEntry {
            stream_type: 0x04,
            stream_id: 0xD1,
            descriptors: pack::hierarchy_descriptor(pack::HIERARCHY_EXTENSION, 3, 2).to_vec(),
        },
        pack::PsmEntry {
            stream_type: 0x04,
            stream_id: 0xC1,
            descriptors: pack::hierarchy_descriptor(pack::HIERARCHY_BASE, 2, 0).to_vec(),
        },
    ];
    let m = pack::psm(&[], &e).unwrap();
    let ps = scan_pack(
        &[
            (0xE0, scan_video()),
            (0xD1, vec![0x7F, 0xF1, 0x23, 0x45]),
            (0xC1, vec![0xFF, 0xFD, 0xC4, 0x00, 0, 0]),
        ],
        Some(&m),
    );
    let s = scan::scan_streams(&ps).unwrap();
    let audio: Vec<(u16, bool)> = s
        .iter()
        .filter_map(|x| match x {
            DiscStream::Audio(a) => Some((a.pid, a.is_mp2_extension())),
            _ => None,
        })
        .collect();
    assert_eq!(audio, vec![(0xD1, true), (0xC1, false)]);
}

// Design §4 step 3 (MPEG audio: "header + mc_header"): a 13818-3 multichannel base reports
// its main programme's channel count, not the 2 of its MPEG-1 header.
#[test]
fn mpeg_audio_channels_come_from_the_mc_header() {
    use packetizer::test_util::mp2::{MC_3_2_LFE, STEREO_256, Spec, write};
    let f = write(Spec {
        mc: Some(MC_3_2_LFE),
        ..STEREO_256
    })
    .0;
    let ps = scan_pack(&[(0xE0, scan_video()), (0xC0, f.repeat(4))], None);
    let s = scan::scan_streams(&ps).unwrap();
    assert!(
        matches!(&s[1], DiscStream::Audio(a) if a.channels == AudioChannels::Surround51),
        "{:?}",
        s[1]
    );
}

#[test]
fn a_map_with_a_bad_crc_is_ignored() {
    let e = [pack::PsmEntry {
        stream_type: 0x02,
        stream_id: 0xE0,
        descriptors: vec![],
    }];
    let mut m = pack::psm(&[], &e).unwrap();
    assert!(scan::parse_map(&m).is_some());
    let n = m.len();
    m[n - 1] ^= 1;
    assert!(scan::parse_map(&m).is_none());
}

// An extension listed before its base still routes to the base's output, so the base keeps
// its hierarchy descriptor.
#[test]
fn an_extension_ahead_of_its_base_still_finds_it() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    fx.title.streams.swap(1, 2);
    let sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let ext = sink
        .outs
        .iter()
        .find_map(|o| match o.kind {
            OutKind::Extension { base_out } => Some(base_out),
            _ => None,
        })
        .unwrap();
    assert_eq!(sink.outs[ext].spec.stream_id, 0xC0);
    assert!(matches!(
        sink.outs[ext].kind,
        OutKind::MpegAudio { has_ext: true }
    ));
}

// A source that never spans the 1 s origin window cannot grow the window without bound.
#[test]
fn the_origin_window_is_byte_capped() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let f = pes_frame(1, VIDEO_START_NS, true, vec![0x55; 1 << 20]);
    for _ in 0..(HOLD_CAP_BYTES >> 20) + 2 {
        sink.write(&f).unwrap();
    }
    assert!(sink.offset.is_some(), "the origin was never forced");
    assert!(sink.window_bytes <= HOLD_CAP_BYTES);
}

// A failed finish stays failed: a retry is not an Ok on a truncated stream.
#[test]
fn a_second_finish_after_an_error_is_an_error() {
    let fx = fixture(&Opts::default());
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    assert!(sink.finish().is_err());
    assert!(sink.finish().is_err());
}

// One 0xBD entry in the map expands to the FMKV sub-streams once, however often it is listed.
#[test]
fn repeated_private_map_entries_do_not_multiply_tracks() {
    let mut e = vec![pack::PsmEntry {
        stream_type: 0x02,
        stream_id: 0xE0,
        descriptors: vec![],
    }];
    for _ in 0..40 {
        e.push(pack::PsmEntry {
            stream_type: 0x06,
            stream_id: 0xBD,
            descriptors: vec![],
        });
    }
    let subs: Vec<pack::SubStreamInfo> = (0x80..0x84)
        .map(|sub_id| pack::SubStreamInfo {
            sub_id,
            lang: *b"eng",
            forced: false,
        })
        .collect();
    let info = pack::fmkv_descriptors(&subs, None);
    let m = pack::psm(&info, &e).unwrap();
    let ps = scan_pack(&[(0xE0, scan_video())], Some(&m));
    let s = scan::scan_streams(&ps).unwrap();
    assert_eq!(s.len(), 1 + subs.len(), "{}", s.len());
}

// SD colour follows the line count as the DVD scan does: 480/240 is SMPTE 170M, 576/288
// BT.470BG, and only HD is BT.709.
#[test]
fn scanned_sd_video_takes_its_standards_colour() {
    let colour = |h: u16| {
        let mut v = seq_header(720, h, 3, 112, false);
        v.extend(test_es::mpeg2_pic(1, 3));
        let s = scan::scan_streams(&scan_pack(&[(0xE0, v)], None)).unwrap();
        match &s[0] {
            DiscStream::Video(v) => v.color_space,
            _ => unreachable!(),
        }
    };
    assert_eq!(colour(480), ColorSpace::Smpte170m);
    assert_eq!(colour(576), ColorSpace::Bt470bg);
    assert_eq!(colour(288), ColorSpace::Bt470bg);
    assert_eq!(colour(1080), ColorSpace::Bt709);
}

// A sequence_display_extension that signals BT.709 wins over the SD line count.
#[test]
fn scanned_sd_video_keeps_its_signalled_colour() {
    let mut v = seq_header(720, 480, 3, 112, false);
    v.extend([0, 0, 1, 0xB5, 0x23, 1, 1, 1, 0, 0, 0, 0]);
    v.extend(test_es::mpeg2_pic(1, 3));
    let s = scan::scan_streams(&scan_pack(&[(0xE0, v)], None)).unwrap();
    match &s[0] {
        DiscStream::Video(v) => assert_eq!(v.color_space, ColorSpace::Bt709),
        _ => unreachable!(),
    }
}

// A 16-bit source's native 16-bit frames pack back to a 16-bit DVD quantization.
#[test]
fn native_16_bit_lpcm_frames_pack_as_16_bit() {
    let mut fx = fixture(&Opts::default());
    fx.title.codec_privates[5] = Some(b"DVLP\x10".to_vec());
    let sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let mut sink = sink;
    let out = sink.route[5].unwrap();
    // 4 stereo 16-bit frames read as 6 only if (wrongly) treated as 24-bit.
    let aus = sink.lpcm_aus(out, 0, &[0x12, 0x34, 0x56, 0x78].repeat(4), true);
    assert_eq!(aus.len(), 1);
    assert_eq!((aus[0].lpcm_bits, aus[0].data.len()), (16, 16));
}

// A multi-clip playlist's source PTS restarts at a join: the sink must place the next clip
// after the first (the timeline corrector the MKV muxer uses), never on top of it.
#[test]
fn a_clip_join_pts_reset_continues_the_timeline() {
    let fx = fixture(&Opts {
        lpcm: false,
        ..Opts::default()
    });
    let mut sink = MpgSink::create(Vec::new(), &fx.title).expect("create");
    for _clip in 0..2 {
        for f in &fx.frames {
            sink.write(f).expect("write");
        }
    }
    sink.finish().expect("finish");
    let out = sink.into_writer();
    let parsed = replay::parse(&out).expect("parses");
    let pts: Vec<u64> = parsed
        .pes
        .iter()
        .filter(|x| x.key == (0xE0, None))
        .filter_map(|x| x.pts)
        .collect();
    let span = pts.iter().max().unwrap() - pts.iter().min().unwrap();
    // Two 6 s clips: the output spans ~12 s, not one clip's 6 s.
    assert!(span >= 11 * 90_000, "span {span} ticks");
}

// A track first seen after the origin window with a timestamp below the origin is clamped
// to 0 and counted, never wrapped through a negative-to-unsigned cast.
#[test]
fn a_timestamp_below_the_origin_is_clamped_and_counted() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let mut f = pes_frame(1, VIDEO_START_NS, true, vec![0x55; 1 << 20]);
    for _ in 0..(HOLD_CAP_BYTES >> 20) + 2 {
        sink.write(&f).unwrap();
    }
    assert_eq!(sink.counters().origin_saturated, 0);
    f.pts = VIDEO_START_NS - 3_000 * MS;
    f.data = vec![0x55; 64];
    sink.write(&f).unwrap();
    assert_eq!(sink.counters().origin_saturated, 1);
    sink.finish().unwrap();
    let out = sink.mux.take().unwrap().into_writer();
    let parsed = replay::parse(&out).unwrap();
    assert!(
        parsed
            .pes
            .iter()
            .any(|x| x.key.0 == 0xC0 && x.pts == Some(0)),
        "the clamped AU is stamped 0"
    );
}

// MS-5/MS-6: the system header's audio and video bounds count the carried streams, and the
// video buffer bound is vbv_buffer_size + 8 KiB in 1024-byte units.
#[test]
fn the_system_header_states_the_bounds() {
    let r = run(&fixture(&Opts::default()));
    let sh = &r.parsed.system_headers[0].1;
    // Six audio streams (MP2 base and extension, AC-3, DTS, two LPCM); subpictures are not audio.
    assert_eq!(sh[9] >> 2, 6, "audio_bound");
    assert_eq!(sh[10] & 0x1F, 1, "video_bound");
    let video = sh[12..].chunks(3).find(|e| e[0] == 0xE0).unwrap();
    let size = u16::from(video[1] & 0x1F) << 8 | u16::from(video[2]);
    assert_eq!(video[1] & 0x20, 0x20, "scale 1024");
    assert_eq!(u64::from(size), (112 * 2048 + 8192) / 1024);
}

// The sequence_extension's vbv_buffer_size_extension carries the high bits of the buffer size.
#[test]
fn vbv_extension_bits_extend_the_size() {
    let mut h = seq_header(720, 576, 3, 112, false);
    let e = h.windows(4).position(|w| w == [0, 0, 1, 0xB5]).unwrap() + 4;
    h[e + 4] = 2;
    assert_eq!(vbv_bytes(&h), Some(((2u64 << 10) | 112) * 2048));
}

// MPG's first pack rate is R0: SD pictures at the SD base rate, HD at the HD one.
#[test]
fn the_base_rate_follows_the_picture_height() {
    let first_rate = |res| {
        let mut fx = fixture(&Opts {
            secs: 2,
            ..Opts::default()
        });
        if let DiscStream::Video(v) = &mut fx.title.streams[0] {
            v.resolution = res;
        }
        run(&fx).parsed.packs[0].rate
    };
    assert_eq!(first_rate(Resolution::R576i), R0_SD);
    assert_eq!(first_rate(Resolution::R1080i), R0_HD);
}

// MS-22: a base layer is 11172 audio (0x03) when its header says MPEG-1, 13818-3 (0x04) when
// the ID bit marks a low-sampling-frequency stream.
#[test]
fn the_mp2_stream_type_follows_the_header_id_bit() {
    let stream_type = |id_byte: u8| {
        let mut fx = fixture(&Opts {
            lpcm: false,
            spu_tracks: 0,
            secs: 2,
            ..Opts::default()
        });
        fx.title.streams.truncate(2);
        for f in fx.frames.iter_mut().filter(|f| f.track == 1) {
            f.data[1] = id_byte;
        }
        fx.frames.retain(|f| f.track <= 1);
        let r = run(&fx);
        let m = &r.parsed.psms[0].1;
        let info = usize::from(u16::from_be_bytes([m[8], m[9]]));
        let es = &m[12 + info..m.len() - 4];
        let n = usize::from(u16::from_be_bytes([es[2], es[3]]));
        let audio = &es[4 + n..];
        assert_eq!(audio[1], 0xC0);
        audio[0]
    };
    assert_eq!(stream_type(0xFD), 0x03);
    assert_eq!(stream_type(0xF5), 0x04);
}

// EOF pads the last partial LPCM packing unit with silence rather than dropping its samples.
#[test]
fn a_partial_lpcm_unit_at_eof_is_padded_not_lost() {
    let mut fx = fixture(&Opts {
        secs: 2,
        ..Opts::default()
    });
    let last = fx.frames.iter().rfind(|f| f.track == 6).unwrap();
    // Three stereo 24-bit sample frames: under any packing unit.
    let tail = Frame {
        pts: last.pts + 10 * MS,
        data: vec![0x21; 3 * 6],
        ..last.clone()
    };
    fx.frames.push(tail);
    let r = run(&fx);
    let want: usize = fx
        .frames
        .iter()
        .filter(|f| f.track == 6)
        .map(|f| f.data.len())
        .sum();
    let mut parser = packetizer::codec::lpcm::LpcmParser::new_dvd();
    let mut got = 0;
    for x in r.parsed.pes.iter().filter(|x| x.key == (0xBD, Some(0xA1))) {
        let mut data = x.sub_hdr[4..7].to_vec();
        data.extend_from_slice(&x.es);
        let pes = pes_packet(0, x.pts.map(|p| p as i64), data);
        got += parser
            .parse(&pes)
            .iter()
            .map(|f| f.data.len())
            .sum::<usize>();
    }
    assert!(got >= want, "{got} bytes out of {want} in");
}

// Without a map the tracks sort video, MPEG audio, private audio by sub-stream, then
// subpictures, whatever the order the packets arrive in; 0x80-0x87 is AC-3, 0x88-0x8F DTS.
#[test]
fn an_unmapped_scan_orders_tracks_and_labels_private_audio() {
    let private = |sub: u8| {
        let mut d = vec![sub, 1, 0, 1];
        d.resize(16, 0);
        (0xBD, d)
    };
    let ps = scan_pack(
        &[
            private(0x20),
            private(0x88),
            private(0x80),
            (0xC0, vec![0xFF, 0xFD, 0xC4, 0x00, 0, 0]),
            (0xE0, scan_video()),
        ],
        None,
    );
    let s = scan::scan_streams(&ps).unwrap();
    let got: Vec<String> = s
        .iter()
        .map(|x| match x {
            DiscStream::Video(_) => "video".into(),
            DiscStream::Audio(a) => format!("{:?}:{:#x}", a.codec, a.pid),
            DiscStream::Subtitle(t) => format!("{:?}", t.codec),
        })
        .collect();
    assert_eq!(
        got,
        ["video", "Mp2:0xc0", "Ac3:0xbd80", "Dts:0xbd88", "DvdSub"]
    );
}

// An extension whose map pairs it with a base other than 0xC0|n is left out, and so is one
// whose base is itself an extension.
#[test]
fn a_map_pairing_an_extension_with_the_wrong_base_drops_it() {
    let entry = |stream_type, stream_id, descriptors| pack::PsmEntry {
        stream_type,
        stream_id,
        descriptors,
    };
    let e = [
        entry(0x02, 0xE0, vec![]),
        entry(
            0x04,
            0xC0,
            pack::hierarchy_descriptor(pack::HIERARCHY_BASE, 0, 0).to_vec(),
        ),
        entry(
            0x04,
            0xC1,
            pack::hierarchy_descriptor(pack::HIERARCHY_BASE, 2, 0).to_vec(),
        ),
        // 0xD1 embeds layer 0 (base 0xC0), but the IR pairs 0xD1 only with 0xC1.
        entry(
            0x04,
            0xD1,
            pack::hierarchy_descriptor(pack::HIERARCHY_EXTENSION, 3, 0).to_vec(),
        ),
    ];
    let m = pack::psm(&[], &e).unwrap();
    let ps = scan_pack(
        &[
            (0xE0, scan_video()),
            (0xC0, vec![0xFF, 0xFD, 0xC4, 0x00, 0, 0]),
            (0xC1, vec![0xFF, 0xFD, 0xC4, 0x00, 0, 0]),
            (0xD1, vec![0x7F, 0xF1, 0x23, 0x45]),
        ],
        Some(&m),
    );
    let s = scan::scan_streams(&ps).unwrap();
    let pids: Vec<u16> = s
        .iter()
        .filter_map(|x| match x {
            DiscStream::Audio(a) => Some(a.pid),
            _ => None,
        })
        .collect();
    assert_eq!(pids, vec![0xC0, 0xC1]);
}

// The pack clock never moves back, so a return from damaged timestamps must land after them.
#[test]
fn a_damaged_forward_jump_does_not_strand_the_rest() {
    let mut fx = fixture(&Opts {
        secs: 3,
        spu_tracks: 0,
        lpcm: false,
        ..Opts::default()
    });
    let video = fx.frames.iter_mut().filter(|f| f.track == 0);
    for f in video.skip(20).take(2) {
        f.pts += 600_000 * MS;
    }
    let r = run(&fx);
    let pts: Vec<u64> = (r.parsed.pes.iter())
        .filter(|x| x.key == (0xE0, None))
        .filter_map(|x| x.pts)
        .collect();
    assert_eq!(pts.len(), 70);
    assert!(pts.iter().all(|&p| p != 0), "{pts:?}");
    // The writer closes the quiet gap the jump leaves, so what follows lands after picture 19.
    let shown = &pts[18..30];
    assert!(pts[22..].iter().all(|&p| p > pts[19]), "{shown:?}");
    let mut tail = pts[30..].to_vec();
    tail.sort_unstable();
    assert!(tail.windows(2).all(|w| w[1] - w[0] == 3_600), "{tail:?}");
}

#[test]
fn the_origin_window_charges_tiny_frames() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let f = pes_frame(1, VIDEO_START_NS, true, vec![0x55]);
    for _ in 0..1000 {
        sink.write(&f).unwrap();
    }
    assert!(sink.window_bytes >= 1000 * std::mem::size_of::<(usize, RelAu)>());
}

// A file cut mid-GOP: the first sequence header lies past the first 64 KiB of the video.
#[test]
fn a_late_sequence_header_is_found() {
    let streams = scan::scan_streams(&clear_ps_with_lead(false, 0, 100_000).0).unwrap_or_default();
    assert!(
        streams.iter().any(
            |s| matches!(s, DiscStream::Video(v) if v.resolution != titles::Resolution::Unknown)
        ),
        "{streams:?}"
    );
}

// One header nothing confirms does not make an extension stream audio.
#[test]
fn a_false_sync_does_not_hide_an_extension() {
    let ps = scan_pack(
        &[
            (0xE0, scan_video()),
            (0xC0, vec![0xFF, 0xFD, 0xC4, 0x00, 0, 0]),
            (0xD0, vec![0xFF, 0xFD, 0xC4, 0x00, 0x7F, 0xF1, 0x23, 0x45]),
        ],
        None,
    );
    let s = scan::scan_streams(&ps).unwrap();
    assert!(
        matches!(&s[2], DiscStream::Audio(a) if a.is_mp2_extension()),
        "{:?}",
        s[2]
    );
}

// The samples carried across a depth rise are kept. 479-frame IR frames against 2-frame
// units leave one carried at every other frame.
#[test]
fn an_lpcm_depth_rise_keeps_every_sample() {
    let mut fx = fixture(&Opts {
        spu_tracks: 0,
        ..Opts::default()
    });
    let half = fx.frames.len() / 2;
    let mut input = Vec::new();
    for (i, f) in fx.frames.iter_mut().enumerate() {
        if f.track != 5 {
            continue;
        }
        f.data.truncate(479 * 6);
        let low = if i < half { 0x80 } else { 0x81 };
        for s in f.data.as_chunks_mut::<3>().0 {
            s[2] = low;
        }
        input.extend_from_slice(&f.data);
    }
    let r = run(&fx);
    let mut out = Vec::new();
    for pes in r.parsed.pes.iter().filter(|p| p.key == (0xBD, Some(0xA0))) {
        match pes.sub_hdr[5] >> 6 {
            0 => {
                for s in pes.es.as_chunks::<2>().0 {
                    out.extend_from_slice(&[s[0], s[1], 0]);
                }
            }
            // Stereo groups: four 16-bit words, then their low bits.
            1 => {
                for g in pes.es.as_chunks::<10>().0 {
                    for k in 0..4usize {
                        let b = g[8 + k / 2];
                        let low = if k.is_multiple_of(2) {
                            b & 0xF0
                        } else {
                            b << 4
                        };
                        out.extend_from_slice(&[g[2 * k], g[2 * k + 1], low]);
                    }
                }
            }
            _ => {
                for g in pes.es.as_chunks::<12>().0 {
                    for k in 0..4 {
                        out.extend_from_slice(&[g[2 * k], g[2 * k + 1], g[8 + k]]);
                    }
                }
            }
        }
    }
    assert!(out.len() >= input.len() && out.len() < input.len() + 12);
    assert!(out[..input.len()] == input[..], "samples changed");
    assert!(out[input.len()..].iter().all(|&b| b == 0));
}

// A writer whose `left`-th `write` call fails; the calls before and after it succeed.
struct FailOnce {
    out: Vec<u8>,
    left: usize,
}

impl std::io::Write for FailOnce {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let fail = self.left == 1;
        self.left = self.left.saturating_sub(1);
        if fail {
            return Err(std::io::Error::other("full"));
        }
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// The pack of a failed write is gone, so the file cannot be finished as a good one.
#[test]
fn finish_after_a_failed_write_is_an_error() {
    let fx = fixture(&Opts::default());
    let writer = FailOnce {
        out: Vec::new(),
        left: 3,
    };
    let mut sink = MpgSink::create(writer, &fx.title).unwrap();
    let failed = fx.frames.iter().any(|f| sink.write(f).is_err());
    assert!(failed, "the third pack write fails");
    assert!(sink.finish().is_err());
}

#[test]
fn video_that_never_reached_a_keyframe_is_undelivered() {
    let fx = fixture(&Opts::default());
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    for f in &fx.frames {
        let mut f = f.clone();
        f.keyframe &= f.track != 0;
        sink.write(&f).unwrap();
    }
    sink.finish().unwrap();
    assert_eq!(sink.undelivered_streams(), vec![0]);

    // Control: video dropped ahead of the first keyframe is not a lost track.
    let mut sink = MpgSink::create(Vec::new(), &fx.title).unwrap();
    let early = fx
        .frames
        .iter()
        .find(|f| f.track == 0 && !f.keyframe)
        .unwrap();
    sink.write(early).unwrap();
    for f in &fx.frames {
        sink.write(f).unwrap();
    }
    sink.finish().unwrap();
    assert!(sink.undelivered_streams().is_empty());
}

#[test]
fn a_mapped_aac_stream_is_left_out_with_a_warning() {
    use packetizer::test_util::mp2::{STEREO_256, write};
    let entry = |stream_type, stream_id| pack::PsmEntry {
        stream_type,
        stream_id,
        descriptors: Vec::new(),
    };
    let map = pack::psm(&[], &[entry(0x02, 0xE0), entry(0x0F, 0xC0)]).unwrap();
    let adts = vec![0xFF, 0xF1, 0x4C, 0x80, 0x01, 0x1F, 0xFC, 0, 0, 0];
    let ps = scan_pack(&[(0xE0, scan_video()), (0xC0, adts)], Some(&map));
    let (s, events) = crate::testlog::capture(|| scan::scan_streams(&ps).unwrap());
    assert!(
        !s.iter().any(|s| matches!(s, DiscStream::Audio(_))),
        "{s:?}"
    );
    let warns = events.iter().filter(|e| e.level == tracing::Level::WARN);
    assert_eq!(warns.count(), 1, "{events:?}");

    // Control: real MPEG audio frames show the map type is wrong.
    let mpa = write(STEREO_256).0.repeat(4);
    let ps = scan_pack(&[(0xE0, scan_video()), (0xC0, mpa)], Some(&map));
    let s = scan::scan_streams(&ps).unwrap();
    assert!(s.iter().any(|s| matches!(s, DiscStream::Audio(_))), "{s:?}");
}

// The file carries one palette: a track with another one is named in the log.
#[test]
fn a_second_palette_is_reported() {
    let two = Opts {
        spu_tracks: 2,
        ..Opts::default()
    };
    let warned = |fx: &Fx| {
        let (_, events) = crate::testlog::capture(|| {
            run(fx);
        });
        events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN && e.message().contains("one palette"))
            .count()
    };
    assert_eq!(warned(&fixture(&two)), 0, "equal palettes");
    let mut fx = fixture(&two);
    let other = titles::dvd_streams::format_palette(&[[0, 0x40, 0x80, 0x80]; 16], 720, 576);
    let second = fx
        .title
        .streams
        .iter_mut()
        .filter_map(|s| match s {
            DiscStream::Subtitle(t) => Some(t),
            _ => None,
        })
        .nth(1)
        .expect("two subtitle tracks");
    second.codec_data = Some(other.into());
    assert_eq!(warned(&fx), 1);
}

#[test]
fn an_inconsistent_map_is_not_called_a_crc_failure() {
    let mut m = pack::psm(
        &[],
        &[pack::PsmEntry {
            stream_type: 0x02,
            stream_id: 0xE0,
            descriptors: vec![],
        }],
    )
    .unwrap();
    // program_stream_info_length past the end, under a CRC_32 that is right.
    m[9] = 0xF0;
    let n = m.len() - 4;
    let crc = pack::crc32(&m[..n]);
    m[n..].copy_from_slice(&crc.to_be_bytes());
    let ps = scan_pack(&[(0xE0, scan_video())], Some(&m));
    let (streams, events) = crate::testlog::capture(|| scan::scan_streams(&ps));
    assert!(streams.is_some());
    let warned = |text: &str| {
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.message().contains(text))
    };
    assert!(warned("inconsistent"), "{events:?}");
    assert!(!warned("fails its CRC_32"), "{events:?}");
}

// Marks on a third of the clip's file: more is dropped than kept, and the mux is whole.
#[test]
fn a_half_shown_clip_finishes() {
    let mut fx = fixture(&Opts {
        secs: 12,
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    fx.title.clips = vec![clip("00001", 202_500, 382_500)];
    let mut sink = MpgSink::create(Vec::new(), &fx.title).expect("create");
    for f in &fx.frames {
        sink.write(f).expect("write");
    }
    sink.finish().expect("finishes");
}

// Frames of one damaged far time say nothing about how much the window holds.
#[test]
fn far_timestamps_do_not_close_the_origin_window() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let video = fx.frames.iter().find(|f| f.track == 0).unwrap();
    for n in [1, 2] {
        let mut sink = MpgSink::create(Vec::new(), &fx.title).expect("create");
        let mut far = fx.frames.iter().find(|f| f.track == 1).unwrap().clone();
        far.pts += 3_600_000 * MS;
        for _ in 0..n {
            sink.write(&far).expect("write");
            far.pts += 24 * MS;
        }
        sink.write(video).expect("write");
        assert!(sink.offset.is_none(), "{n} far frames");
        assert!(sink.deriver.pending(), "{n} far frames");
    }
}

// One sound frame with a damaged early time must not push the whole title back.
#[test]
fn a_lone_early_timestamp_is_not_the_start() {
    let mut fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    for f in &mut fx.frames {
        f.pts += 199_500 * MS;
    }
    let mut early = fx.frames.iter().find(|f| f.track == 1).unwrap().clone();
    early.pts = 100_000 * MS;
    fx.frames.insert(0, early);
    let r = run(&fx);
    let first_video = r
        .parsed
        .pes
        .iter()
        .find(|x| x.key.0 == 0xE0)
        .and_then(|x| x.pts)
        .expect("video");
    assert!(first_video <= ORIGIN_TICKS as u64 + 90_000, "{first_video}");
}

// One damaged PES time stamps several sound frames: they are not the title's start.
#[test]
fn a_run_of_early_timestamps_is_not_the_start() {
    // `n` frames of the first sound track, 24 ms apart from `from`, ahead of a late title.
    let early = |from: i64, n: i64| {
        let mut fx = fixture(&Opts {
            lpcm: false,
            spu_tracks: 0,
            ..Opts::default()
        });
        for f in &mut fx.frames {
            f.pts += 199_500 * MS;
        }
        let sound = fx.frames.iter().find(|f| f.track == 1).unwrap().clone();
        let stamped: Vec<Frame> = (0..n)
            .map(|k| Frame {
                pts: from + k * 24 * MS,
                ..sound.clone()
            })
            .collect();
        fx.frames.splice(0..0, stamped);
        fx
    };
    let r = run(&early(180_000 * MS, 2));
    let first_video = r
        .parsed
        .pes
        .iter()
        .find(|x| x.key.0 == 0xE0)
        .and_then(|x| x.pts)
        .expect("video");
    assert!(first_video <= ORIGIN_TICKS as u64 + 90_000, "{first_video}");
    assert_eq!(r.counters.origin_dropped, 2);
    // Over a second of them is a real start.
    assert_eq!(run(&early(188_000 * MS, 50)).counters.origin_dropped, 0);
}

#[test]
fn a_stray_byte_does_not_lose_the_palette() {
    let clean = titles::dvd_streams::format_palette(&[[0, 0x80, 0x80, 0x80]; 16], 720, 576);
    let stray = [&b"# \xFF\n"[..], &clean[..]].concat();
    assert!(idx_palette(&stray).is_some());
    assert_eq!(idx_palette(&stray), idx_palette(&clean));
}

// A track whose every frame fell outside the clip marks is missing from the file.
#[test]
fn a_track_emptied_by_the_marks_is_named() {
    for (shift, want) in [(100_000 * MS, vec![4usize]), (0, vec![])] {
        let mut fx = fixture(&Opts {
            secs: 12,
            lpcm: false,
            spu_tracks: 0,
            ..Opts::default()
        });
        fx.title.clips = vec![clip("00001", 0, 13 * 45_000)];
        let mut sink = MpgSink::create(Vec::new(), &fx.title).expect("create");
        for f in &mut fx.frames {
            if f.track == 4 {
                f.pts += shift;
            }
            sink.write(f).expect("write");
        }
        sink.finish().expect("finishes");
        assert_eq!(sink.undelivered_streams(), want, "shift {shift}");
    }
}
