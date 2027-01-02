//! `mpg://` through the library: a file is opened, descrambled, read and written again.

use crate::css::lfsr::scramble_sector;
use crate::disc::{
    AudioChannels, Codec, ContentFormat, DiscTitle, Resolution, Stream as DiscStream,
};
use mpeg::mpg::{pack, scan};
use mpeg::ps::{PsDemuxer, PsPacket};
use mpeg::test_util::{Fx, Opts, clear_ps, clear_ps_with_lead, fixture, native_depth, write_mpg};
use packetizer::Frame;
use packetizer::codec::ns_to_ticks;
use packetizer::decode_ts::test_es;
use packetizer::test_util::pes_packet;
use std::collections::BTreeMap;

#[test]
fn mpg_urls_parse() {
    let u = crate::mux::resolve::parse_url("mpg:///out/x.mpg");
    assert_eq!(u.scheme(), "mpg");
    assert_eq!(u.path_str(), "/out/x.mpg");
}

#[test]
fn the_generic_fit_report_is_the_mpg_plan() {
    let fx = fixture(&Opts::default());
    let r = crate::mux::fit::fit_report(&crate::mux::resolve::parse_url("mpg:///o.mpg"), &fx.title);
    assert_eq!(r.included, (0..fx.title.streams.len()).collect::<Vec<_>>());
    assert!(r.skipped.is_empty());
}

fn temp_path(tag: &str) -> std::path::PathBuf {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    std::env::temp_dir().join(format!("fmkv-mpg-{tag}-{}-{n}.mpg", std::process::id()))
}

fn read_all(path: &std::path::Path) -> std::io::Result<(DiscTitle, Vec<Frame>)> {
    // The sector pipeline spawns a prefetcher (a Drive holder).
    let _g = crate::sector::prefetched::holder_test_lock();
    let url = format!("mpg://{}", path.display());
    let mut input =
        crate::mux::resolve::input(&url, &Default::default(), &crate::ctx::Ctx::default())?;
    let mut frames = Vec::new();
    while let Some(f) = input.read()? {
        frames.push(f);
    }
    Ok((input.info().clone(), frames))
}

fn by_track(frames: &[Frame]) -> BTreeMap<usize, Vec<&Frame>> {
    let mut m: BTreeMap<usize, Vec<&Frame>> = BTreeMap::new();
    for f in frames {
        m.entry(f.track).or_default().push(f);
    }
    m
}

fn tracks_match(fx_frames: &BTreeMap<usize, Vec<(i64, Vec<u8>)>>, got: &[Frame], lpcm: &[usize]) {
    let got = by_track(got);
    let mut offset = None;
    for (t, want) in fx_frames {
        let g = got
            .get(t)
            .unwrap_or_else(|| panic!("track {t} read nothing"));
        if lpcm.contains(t) {
            let a: Vec<u8> = g.iter().flat_map(|f| f.data.iter().copied()).collect();
            let b: Vec<u8> = want.iter().flat_map(|f| f.1.iter().copied()).collect();
            assert_eq!(a, native_depth(b), "LPCM track {t}");
            continue;
        }
        let mut w: Vec<&(i64, Vec<u8>)> = want.iter().collect();
        let mut g: Vec<&&Frame> = g.iter().collect();
        w.sort_by_key(|f| f.0);
        g.sort_by_key(|f| f.pts);
        assert_eq!(g.len(), w.len(), "track {t} frame count");
        for (a, b) in g.iter().zip(&w) {
            assert_eq!(a.data, b.1, "track {t} frame bytes");
            let d = ns_to_ticks(a.pts) - ns_to_ticks(b.0);
            assert_eq!(
                *offset.get_or_insert(d),
                d,
                "track {t}: one constant tick offset (J16)"
            );
        }
    }
}

// Design §4 steps 2-3 and §7 round trips: our own program stream reads back, stream for
// stream, with the metadata the map carries (ISO 639, the extension, FMKV languages,
// forced flag and palette) and every frame's bytes and PTS (modulo one tick offset).
#[test]
fn an_mpg_file_reads_back_through_the_ps_pipeline() {
    let fx = fixture(&Opts::default());
    let path = temp_path("rt");
    std::fs::write(&path, write_mpg(&fx.title, &fx.frames)).unwrap();
    let (title, frames) = read_all(&path).unwrap();
    let kinds: Vec<(u16, Codec, String)> = title
        .streams
        .iter()
        .map(|s| match s {
            DiscStream::Video(v) => (v.pid, v.codec, String::new()),
            DiscStream::Audio(a) => (a.pid, a.codec, a.language.to_string()),
            DiscStream::Subtitle(t) => (t.pid, t.codec, t.language.to_string()),
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            (0xE0, Codec::Mpeg2, String::new()),
            (0xC0, Codec::Mp2, "eng".into()),
            (0xD0, Codec::Mp2, "eng".into()),
            (0xBD80, Codec::Ac3, "fra".into()),
            (0xBD88, Codec::Dts, "deu".into()),
            (0xBDA0, Codec::Lpcm, "spa".into()),
            (0xBDA1, Codec::Lpcm, "ita".into()),
            (0x20, Codec::DvdSub, "eng".into()),
        ]
    );
    assert!(matches!(&title.streams[2], DiscStream::Audio(a) if a.is_mp2_extension()));
    let DiscStream::Subtitle(sub) = &title.streams[7] else {
        panic!()
    };
    assert!(sub.forced);
    let idx = String::from_utf8_lossy(sub.codec_data.as_deref().expect("a palette"));
    let line = idx.lines().find_map(|l| l.trim().strip_prefix("palette:"));
    let colours = line.expect("a palette line").split(',');
    let good = colours.filter(|c| u32::from_str_radix(c.trim(), 16).is_ok());
    assert_eq!(good.count(), 16);
    tracks_match(&fx.input, &frames, &[5, 6]);
    let _ = std::fs::remove_file(&path);
}

// §7 round trip 1: "PS → IR → mpg → IR: per-track (pts − const, keyframe, data) exactly".
#[test]
fn ps_to_ir_to_mpg_to_ir_is_exact() {
    let fx = fixture(&Opts::default());
    let p1 = temp_path("a");
    std::fs::write(&p1, write_mpg(&fx.title, &fx.frames)).unwrap();
    let (t1, f1) = read_all(&p1).unwrap();
    let p2 = temp_path("b");
    std::fs::write(&p2, write_mpg(&t1, &f1)).unwrap();
    let (t2, f2) = read_all(&p2).unwrap();
    assert_eq!(t1.streams.len(), t2.streams.len());
    let (a, b) = (by_track(&f1), by_track(&f2));
    let mut offset = None;
    for (t, fa) in &a {
        let fb = &b[t];
        if matches!(&t1.streams[*t], DiscStream::Audio(x) if x.codec == Codec::Lpcm) {
            // LPCM IR frames follow the PES they came in; the samples are what round-trips.
            let cat = |f: &Vec<&Frame>| {
                f.iter()
                    .flat_map(|x| x.data.iter().copied())
                    .collect::<Vec<u8>>()
            };
            assert_eq!(cat(fa), cat(fb), "LPCM track {t}");
            continue;
        }
        assert_eq!(fa.len(), fb.len(), "track {t}");
        for (x, y) in fa.iter().zip(fb) {
            assert_eq!((x.keyframe, &x.data), (y.keyframe, &y.data), "track {t}");
            let d = ns_to_ticks(y.pts) - ns_to_ticks(x.pts);
            assert_eq!(*offset.get_or_insert(d), d);
        }
    }
    let _ = (std::fs::remove_file(&p1), std::fs::remove_file(&p2));
}

// Design §4 step 2 (MPG-11, J3): a CSS-scrambled `.vob` is cracked keylessly and read.
#[test]
fn a_css_scrambled_vob_is_descrambled() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let clear = write_mpg(&fx.title, &fx.frames);
    let mut vob = clear.clone();
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let mut scrambled = 0;
    for pk in vob.as_chunks_mut::<{ pack::PACK_BYTES }>().0 {
        // Only a whole-sector video pack with no stuffing, as a DVD encoder writes them.
        if pk[13] & 7 == 0 && pk[17] == 0xE0 && pk[0x14] & 0x30 == 0 {
            pk[0x14] |= 0x10;
            scramble_sector(&key, pk);
            scrambled += 1;
        }
    }
    assert!(scrambled > 10);
    let path = temp_path("css");
    std::fs::write(&path, &vob).unwrap();
    let (_, frames) = read_all(&path).unwrap();
    let want: Vec<u8> = fx.input[&0]
        .iter()
        .flat_map(|f| f.1.iter().copied())
        .collect();
    let got: Vec<u8> = frames
        .iter()
        .filter(|f| f.track == 0)
        .flat_map(|f| f.data.iter().copied())
        .collect();
    assert_eq!(got, want, "descrambled video is byte-identical");
    let _ = std::fs::remove_file(&path);
}

// A CSS-scrambled copy of the fixture's output: every whole-sector video pack scrambled.
fn scrambled_vob(fx: &Fx) -> Vec<u8> {
    let mut vob = write_mpg(&fx.title, &fx.frames);
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    for pk in vob.as_chunks_mut::<{ pack::PACK_BYTES }>().0 {
        if pk[13] & 7 == 0 && pk[17] == 0xE0 && pk[0x14] & 0x30 == 0 {
            pk[0x14] |= 0x10;
            scramble_sector(&key, pk);
        }
    }
    vob
}

// Design §4 step 2.1: "css::resolve_dvd_title_key(… raw = false, halt)". A stop reaches the
// crack, and `--raw` still cracks so the head scan reads the streams (the mux stays raw).
#[test]
fn the_crack_honours_halt_and_runs_under_raw() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let path = temp_path("halt");
    std::fs::write(&path, scrambled_vob(&fx)).unwrap();
    // The sequence header past the first 0x80 bytes of its pack, where CSS scrambles.
    let (lead, _) = clear_ps_with_lead(false, 0, 200);
    let mut vob = lead;
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    for pk in vob.as_chunks_mut::<{ pack::PACK_BYTES }>().0 {
        if pk[0x11] == 0xE0 {
            pk[0x14] |= 0x10;
            scramble_sector(&key, pk);
        }
    }
    let lead_path = temp_path("lead");
    std::fs::write(&lead_path, vob).unwrap();
    let url = format!("mpg://{}", path.display());
    let _g = crate::sector::prefetched::holder_test_lock();
    let halt = crate::halt::Halt::new();
    halt.cancel();
    let e = crate::mux::resolve::input(
        &url,
        &Default::default(),
        &crate::ctx::Ctx::new(halt.clone()),
    )
    .err()
    .expect("a stopped crack is Halted");
    assert_eq!(crate::error::error_code(&e), Some(crate::error::E_HALTED));
    let raw = crate::mux::resolve::InputOptions {
        raw: true,
        ..Default::default()
    };
    let lead_url = format!("mpg://{}", lead_path.display());
    let input = crate::mux::resolve::input(&lead_url, &raw, &crate::ctx::Ctx::default())
        .expect("raw input");
    assert!(
        matches!(&input.info().streams[0], DiscStream::Video(v) if v.resolution == Resolution::R1080p),
        "the head scan read the descrambled sequence header: {:?}",
        input.info().streams.first()
    );
    drop(input);
    let _ = (
        std::fs::remove_file(&path),
        std::fs::remove_file(&lead_path),
    );
}

// Design §4 step 2 (J13): a truncated rip (size not a multiple of 2048) is read, its cut-off
// final packet dropped by the demuxer.
#[test]
fn a_truncated_file_is_read() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut out = write_mpg(&fx.title, &fx.frames);
    out.truncate(out.len() - 1_000);
    let path = temp_path("cut");
    std::fs::write(&path, &out).unwrap();
    let (_, frames) = read_all(&path).unwrap();
    assert!(frames.iter().filter(|f| f.track == 0).count() > 100);
    let _ = std::fs::remove_file(&path);
}

// Design §4 (J6): an ISO/IEC 11172-1 system stream is read, not refused; its MPEG-1 video
// goes out as stream_type 0x01 in an MPEG-2 program stream.
#[test]
fn an_mpeg1_system_stream_is_read_and_remuxed() {
    fn pack1() -> Vec<u8> {
        vec![
            0, 0, 1, 0xBA, 0x21, 0x00, 0x01, 0x00, 0x01, 0x80, 0x1B, 0x83,
        ]
    }
    fn packet(id: u8, pts: Option<u64>, payload: &[u8]) -> Vec<u8> {
        let mut body = vec![0xFF];
        match pts {
            Some(t) => body.extend_from_slice(&[
                0x21 | (((t >> 29) & 0x0E) as u8),
                (t >> 22) as u8,
                1 | (((t >> 14) & 0xFE) as u8),
                (t >> 7) as u8,
                1 | (((t << 1) & 0xFE) as u8),
            ]),
            None => body.push(0x0F),
        }
        body.extend_from_slice(payload);
        let mut p = vec![0, 0, 1, id];
        p.extend_from_slice(&(body.len() as u16).to_be_bytes());
        p.extend(body);
        p
    }
    let mut ps = Vec::new();
    let mut video = Vec::new();
    for k in 0..50u64 {
        let mut pic = if k % 10 == 0 {
            test_es::mpeg1_seq(3)
        } else {
            Vec::new()
        };
        pic.extend(test_es::mpeg2_pic(if k % 10 == 0 { 1 } else { 2 }, 3));
        pic.resize(3_000, 0x55);
        video.push(pic.clone());
        let pts = 45_000 + k * 3_600;
        for (i, chunk) in pic.chunks(2_000).enumerate() {
            ps.extend(pack1());
            ps.extend(packet(0xE0, (i == 0).then_some(pts), chunk));
        }
        let mut a = vec![0xFF, 0xFD, 0xC4, 0x00];
        a.resize(768, 0x33);
        ps.extend(pack1());
        ps.extend(packet(0xC0, Some(pts), &a));
    }
    ps.extend_from_slice(&[0, 0, 1, 0xB9]);
    let path = temp_path("vcd");
    std::fs::write(&path, &ps).unwrap();
    let (title, frames) = read_all(&path).unwrap();
    assert!(matches!(&title.streams[0], DiscStream::Video(v) if v.codec == Codec::Mpeg1));
    let got: Vec<&[u8]> = frames
        .iter()
        .filter(|f| f.track == 0)
        .map(|f| &f.data[..])
        .collect();
    assert_eq!(
        got.len(),
        video.len(),
        "one IR frame per picture (Mpeg2Parser)"
    );
    let out = write_mpg(&title, &frames);
    let map = out.windows(4).position(|w| w == [0, 0, 1, 0xBC]);
    let m = &out[map.expect("a program stream map")..];
    let info = usize::from(u16::from_be_bytes([m[8], m[9]]));
    assert_eq!(
        &m[12 + info..14 + info],
        &[0x01, 0xE0],
        "MPEG-1 video is stream_type 0x01"
    );
    let _ = std::fs::remove_file(&path);
}

// B2: an 11172-1 stream cannot be CSS, and a stuffed 13818-1 pack header moves bytes 0x11
// and 0x14 off the stream_id and PES flags: neither clear file is refused with E7023.
#[test]
fn clear_mpeg1_and_stuffed_mpeg2_are_never_read_as_scrambled() {
    for (mpeg1, stuffing) in [(true, 0), (false, 1), (false, 3)] {
        let (file, es) = clear_ps(mpeg1, stuffing);
        let path = temp_path("clear");
        std::fs::write(&path, &file).unwrap();
        let got = read_all(&path);
        let _ = std::fs::remove_file(&path);
        let (_, frames) = got.unwrap_or_else(|e| panic!("mpeg1={mpeg1} stuffing={stuffing}: {e}"));
        let video: Vec<u8> = frames
            .iter()
            .filter(|f| f.track == 0)
            .flat_map(|f| f.data.iter().copied())
            .collect();
        assert_eq!(video, es, "mpeg1={mpeg1} stuffing={stuffing}");
    }
}

// Scramble every video pack of `ps` whose PES flags sit at 0x14 + its pack stuffing.
fn scramble_video_packs(ps: &mut [u8]) -> usize {
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let mut n = 0;
    for pk in ps.as_chunks_mut::<{ pack::PACK_BYTES }>().0 {
        let at = 0x14 + usize::from(pk[13] & 7);
        if pk[at - 3] == 0xE0 {
            // The test scrambler flags byte 0x14; a stuffed pack's flags are at `at`.
            let b14 = pk[0x14];
            pk[at] |= 0x10;
            scramble_sector(&key, pk);
            if at != 0x14 {
                pk[0x14] = b14;
            }
            n += 1;
        }
    }
    n
}

// Where two byte strings first differ (their lengths when one is a prefix), for a short
// failure message.
fn first_diff(a: &[u8], b: &[u8]) -> Option<(usize, usize, usize)> {
    let at = a.iter().zip(b).position(|(x, y)| x != y);
    (at.is_some() || a.len() != b.len())
        .then(|| (at.unwrap_or(a.len().min(b.len())), a.len(), b.len()))
}

// The video ES a file reads back as, or its error code.
fn read_video(file: &[u8], tag: &str) -> Result<Vec<u8>, Option<u16>> {
    let path = temp_path(tag);
    std::fs::write(&path, file).unwrap();
    let got = read_all(&path);
    let _ = std::fs::remove_file(&path);
    got.map(|(_, frames)| {
        frames
            .iter()
            .filter(|f| f.track == 0)
            .flat_map(|f| f.data.iter().copied())
            .collect()
    })
    .map_err(|e| crate::error::error_code(&e))
}

// B-1: a clear file whose first pack begins with a program stream map (byte 0x14 holds the
// map's version byte) opens, and reads back unchanged.
#[test]
fn a_clear_file_opening_with_a_map_opens() {
    let (body, es) = clear_ps(false, 0);
    let e = [pack::PsmEntry {
        stream_type: 0x02,
        stream_id: 0xE0,
        descriptors: vec![],
    }];
    let map = pack::psm(&[], &e).unwrap();
    let mut first = pack::pack_header(0, 25_200, 0);
    first.extend_from_slice(&map);
    first.extend(pack::padding_pes(pack::PACK_BYTES - first.len()));
    assert!(first[0x14] & 0x30 != 0, "fixture: 0x14 reads as scrambled");
    let file = [first, body].concat();
    let video = read_video(&file, "map-first").map(|v| v.len());
    assert_eq!(video, Ok(es.len()));
}

// m1: an MPEG-2 file whose scrambled packs are all stuffed is judged by the flags where its
// stuffing puts them: descrambled, or refused with E7023, never muxed as ciphertext.
#[test]
fn stuffed_scrambled_packs_are_never_muxed_as_ciphertext() {
    let (mut file, es) = clear_ps(false, 2);
    assert!(scramble_video_packs(&mut file) > 10);
    let video = read_video(&file, "stuffed-css").expect("the key is cracked from a stuffed pack");
    assert_eq!(first_diff(&video, &es), None, "descrambled");
}

// Review: a VOB whose first 33 sectors are zero-filled (a bad-read start) is cracked from its
// first written pack; behind a head of non-pack bytes its scrambled packs are refused (E7023).
// Never muxed as ciphertext.
#[test]
fn a_blank_or_garbled_head_does_not_hide_scrambled_packs() {
    let (mut body, es) = clear_ps(false, 0);
    scramble_video_packs(&mut body);
    let blank = [vec![0; 33 * pack::PACK_BYTES], body.clone()].concat();
    let got = read_video(&blank, "blank-head").map(|v| first_diff(&v, &es));
    assert_eq!(got, Ok(None), "descrambled");
    let garbled = [vec![0x30; 33 * pack::PACK_BYTES], body].concat();
    let got = read_video(&garbled, "garbled-head").map(|v| v.len());
    assert_eq!(got, Err(Some(crate::error::E_CSS_KEY_MISSING)));
}

// m1: scrambling first met past the crack's 50 000-sector budget is refused with E7023 when
// it is read, never muxed as ciphertext.
#[test]
fn scrambling_past_the_crack_budget_is_refused() {
    let (head, _) = clear_ps(false, 0);
    let mut file = head[..head.len() - 4].to_vec();
    let mut pad = pack::pack_header(0, 25_200, 0);
    pad.extend(pack::padding_pes(pack::PACK_BYTES - pad.len()));
    for _ in 0..50_000 {
        file.extend_from_slice(&pad);
    }
    let (mut tail, _) = clear_ps(false, 0);
    scramble_video_packs(&mut tail);
    file.extend(tail);
    let got = read_video(&file, "late-css").map(|v| v.len());
    assert_eq!(got, Err(Some(crate::error::E_CSS_KEY_MISSING)));
}

// m2: in a CSS file, a clear stuffed pack whose byte 0x14 happens to hold set bits (here the
// low byte of PES_packet_length) is read as clear, not "descrambled".
#[test]
fn a_clear_stuffed_pack_in_a_css_file_is_left_clear() {
    let (mut first, es1) = clear_ps(false, 0);
    scramble_video_packs(&mut first);
    let (second, es2) = clear_ps(false, 1);
    assert!(
        second
            .as_chunks::<{ pack::PACK_BYTES }>()
            .0
            .iter()
            .any(|pk| pk[0x14] & 0x30 != 0),
        "fixture: a clear stuffed pack reads as scrambled at 0x14"
    );
    let mut file = first[..first.len() - 4].to_vec();
    file.extend(second);
    let video = read_video(&file, "css-then-stuffed").expect("reads");
    assert_eq!(first_diff(&video, &[es1, es2].concat()), None);
}

// D3: a clear file is crack-scanned once; the pipeline is handed that verdict ("clear")
// rather than scanning again because its keys are None.
#[test]
fn a_clear_file_is_crack_scanned_once() {
    let (file, _) = clear_ps(false, 0);
    let path = temp_path("once");
    std::fs::write(&path, &file).unwrap();
    crate::css::CRACK_SCANS.with(|n| n.set(0));
    let got = read_all(&path);
    let _ = std::fs::remove_file(&path);
    got.unwrap();
    assert_eq!(crate::css::CRACK_SCANS.with(|n| n.get()), 1);
}

// Design §4: "A file with no pack start code in its head is not a PS; it fails with E6009".
#[test]
fn a_file_with_no_pack_is_no_streams() {
    let path = temp_path("junk");
    std::fs::write(&path, vec![0x5Au8; 10_000]).unwrap();
    let e = read_all(&path).unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_NO_STREAMS)
    );
    let _ = std::fs::remove_file(&path);
}

// Design §4: one video stream is carried; a second video stream_id is not interleaved into it.
#[test]
fn only_the_chosen_video_stream_is_routed() {
    let (a, es_a) = clear_ps(false, 0);
    let (b, _) = clear_ps(false, 0);
    let mut file = Vec::new();
    let packs_a = a.as_chunks::<{ pack::PACK_BYTES }>().0;
    let packs_b = b.as_chunks::<{ pack::PACK_BYTES }>().0;
    for (pa, pb) in packs_a.iter().zip(packs_b) {
        file.extend_from_slice(pa);
        let mut pb = *pb;
        if pb[0x11] == 0xE0 {
            pb[0x11] = 0xE1;
            for x in &mut pb[0x80..] {
                *x ^= 0x0F;
            }
        }
        file.extend_from_slice(&pb);
    }
    file.extend_from_slice(&[0, 0, 1, 0xB9]);
    let path = temp_path("two-video");
    std::fs::write(&path, &file).unwrap();
    let got = read_all(&path);
    let _ = std::fs::remove_file(&path);
    let (title, frames) = got.unwrap();
    assert_eq!(
        title
            .streams
            .iter()
            .filter(|s| matches!(s, DiscStream::Video(_)))
            .count(),
        1
    );
    let video: Vec<u8> = frames
        .iter()
        .filter(|f| f.track == 0)
        .flat_map(|f| f.data.iter().copied())
        .collect();
    assert_eq!(video, es_a, "0xE0 only");
}

// §7 round trip (mpg → mkv): the driver remuxes an `mpg://` source to `mkv://`; the video
// and AC-3 frames read back from the mkv equal those read from the mpg (modulo one tick
// offset); the extension is the mkv sink's to exclude (M1, J23).
#[test]
fn an_mpg_source_remuxes_to_mkv() {
    use crate::mux::driver::MuxOptions;
    let fx = fixture(&Opts {
        spu_tracks: 0,
        ..Opts::default()
    });
    let mpg = temp_path("src");
    std::fs::write(&mpg, write_mpg(&fx.title, &fx.frames)).unwrap();
    let (_, from_mpg) = read_all(&mpg).unwrap();
    let mkv = std::env::temp_dir().join(format!("fmkv-mpg-out-{}.mkv", std::process::id()));
    let url = format!("mpg://{}", mpg.display());
    let opts = MuxOptions {
        skip_errors: false,
        batch_sectors: 8192,
        raw: false,
        selection: Default::default(),
        title_index: 0,
        ..Default::default()
    };
    let out = {
        let _g = crate::sector::prefetched::holder_test_lock();
        crate::mux::mux_url(
            &url,
            None,
            &format!("mkv://{}", mkv.display()),
            &opts,
            &crate::ctx::Ctx::default(),
        )
        .unwrap()
    };
    assert!(out.completed);
    assert_eq!(
        out.undelivered_streams,
        vec![2],
        "the extension, once seen (J23)"
    );
    let mut input = crate::mux::resolve::input(
        &format!("mkv://{}", mkv.display()),
        &Default::default(),
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    let mut from_mkv = Vec::new();
    while let Some(f) = input.read().unwrap() {
        from_mkv.push(f);
    }
    let codec_of = |t: &DiscTitle, i: usize| match &t.streams[i] {
        DiscStream::Video(v) => v.codec,
        DiscStream::Audio(a) => a.codec,
        DiscStream::Subtitle(s) => s.codec,
    };
    let mkv_title = input.info().clone();
    let pick = |frames: &[Frame], title: &DiscTitle, c: Codec| -> Vec<(i64, Vec<u8>)> {
        frames
            .iter()
            .filter(|f| codec_of(title, f.track) == c)
            .map(|f| (ns_to_ticks(f.pts), f.data.clone()))
            .collect()
    };
    let (_, mpg_title) = (0, read_all(&mpg).unwrap().0);
    let mut offsets: Vec<i64> = Vec::new();
    for c in [Codec::Mpeg2, Codec::Ac3] {
        let (a, b) = (
            pick(&from_mpg, &mpg_title, c),
            pick(&from_mkv, &mkv_title, c),
        );
        assert_eq!(a.len(), b.len(), "{c:?}");
        assert!(a.iter().zip(&b).all(|(x, y)| x.1 == y.1), "{c:?} bytes");
        offsets.extend(a.iter().zip(&b).map(|(x, y)| y.0 - x.0));
    }
    // One origin shift for every frame of every track: no per-track drift or skew.
    offsets.sort_unstable();
    offsets.dedup();
    assert_eq!(offsets.len(), 1, "timestamp offsets differ: {offsets:?}");
    let _ = (std::fs::remove_file(&mpg), std::fs::remove_file(&mkv));
}

// A packet the demuxer drops is a loss the source reports.
#[test]
fn a_malformed_pes_packet_is_an_error_of_the_source() {
    let fx = fixture(&Opts {
        lpcm: false,
        spu_tracks: 0,
        ..Opts::default()
    });
    let mut out = write_mpg(&fx.title, &fx.frames);
    let errors = |bytes: &[u8]| {
        let path = temp_path("malformed");
        std::fs::write(&path, bytes).unwrap();
        // The sector pipeline spawns a prefetcher (a Drive holder).
        let _g = crate::sector::prefetched::holder_test_lock();
        let url = format!("mpg://{}", path.display());
        let mut input =
            crate::mux::resolve::input(&url, &Default::default(), &crate::ctx::Ctx::default())
                .unwrap();
        while input.read().unwrap().is_some() {}
        let errors = input.errors();
        let _ = std::fs::remove_file(&path);
        errors
    };
    assert_eq!(errors(&out), 0);

    let audio: Vec<usize> = out
        .windows(4)
        .enumerate()
        .filter(|(_, w)| *w == [0, 0, 1, 0xC0])
        .map(|(i, _)| i)
        .collect();
    let at = audio[audio.len() / 2];
    // PES_packet_length 20, and a header that claims to be longer than that.
    out[at + 4..at + 6].copy_from_slice(&20u16.to_be_bytes());
    out[at + 8] = 0xFF;
    assert!(errors(&out) > 0);
}

// Two packets in a row with one LPCM layout outvote a damaged first header.
#[test]
fn a_damaged_first_lpcm_header_does_not_set_the_track_layout() {
    let mut head = vec![0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 0, 0, 3, 0xF8];
    for layout in [0x00, 0x01, 0x01] {
        head.extend_from_slice(&[0, 0, 1, 0xBD, 0, 14, 0x81, 0, 0, 0xA0, 1, 0, 1]);
        head.extend_from_slice(&[0x00, layout, 0x80, 1, 2, 3, 4]);
    }
    let streams = scan(&head).expect("a program stream").streams;
    assert!(
        matches!(&streams[0], DiscStream::Audio(a) if a.channels == AudioChannels::Stereo),
        "{streams:?}"
    );

    let mut title = DiscTitle::empty();
    title.streams = streams;
    let (mut parsers, ..) = crate::mux::resolve::build_demux_state(&title, ContentFormat::DvdPs);
    let parser = &mut parsers[0].1;
    let mut demux = PsDemuxer::new();
    let packets: Vec<PsPacket> = demux.feed(&head).into_iter().chain(demux.flush()).collect();
    let mut written = Vec::new();
    for p in packets {
        let pes = pes_packet(0xBDA0, None, p.data);
        written.extend(parser.parse(&pes).into_iter().flat_map(|f| f.data));
    }
    assert_eq!(parser.lost_units(), 1);
    assert_eq!(written, [1, 2, 3, 4, 1, 2, 3, 4]);
    assert_eq!(parser.codec_private().as_deref(), Some(&b"DVLP\x10"[..]));
}
