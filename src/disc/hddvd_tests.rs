use super::*;
use crate::test_util::parts;
use crate::udf::fixture::*;
use titles::test_util::hddvd::{SYNTH_XPL, lay_hddvd_clips, make_hddvd_fs, make_hddvd_fs_xpl};

// The titles of an HD DVD with their streams, as `Disc::finish` gets them.
fn scan_hddvd_titles(reader: &mut dyn SectorSource, udf_fs: &udf::UdfFs) -> Result<Vec<DiscTitle>> {
    let mut titles = titles::scan(reader, udf_fs)?.titles;
    probe_streams(reader, &mut titles)?;
    Ok(titles)
}

// ── codec sniffing ────────────────────────────────────────────────────

#[test]
fn sniff_video_codec_recognizes_h264_vc1_mpeg2() {
    // H.264 SPS NAL (type 7). 0x67/0x27/0x47 all decode to type 7.
    assert_eq!(
        sniff_video_codec(&[0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E]),
        Some(Codec::H264)
    );
    assert_eq!(
        sniff_video_codec(&[0x11, 0x00, 0x00, 0x01, 0x27, 0x64]),
        Some(Codec::H264)
    );
    // VC-1 sequence-header BDU (0x0F).
    assert_eq!(
        sniff_video_codec(&[0x00, 0x00, 0x01, 0x0F, 0xC0]),
        Some(Codec::Vc1)
    );
    // MPEG-2 sequence_header (0xB3).
    assert_eq!(
        sniff_video_codec(&[0x00, 0x00, 0x01, 0xB3, 0x2D]),
        Some(Codec::Mpeg2)
    );
    // A slice/picture-only sample (no SPS/sequence) is indeterminate.
    assert_eq!(sniff_video_codec(&[0x00, 0x00, 0x01, 0x61, 0x9A]), None);
    assert_eq!(sniff_video_codec(&[0xDE, 0xAD, 0xBE, 0xEF]), None);

    // Overlap regression: a picture_start_code (0x00) with payload 00 00
    // must advance a full 4 bytes so the code byte isn't re-read as a new
    // marker; the real MPEG-2 sequence header after it must still be found.
    assert_eq!(
        sniff_video_codec(&[0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0xB3, 0x2D]),
        Some(Codec::Mpeg2)
    );
    // A lone picture_start_code with a 00-heavy payload and no following real
    // start code stays indeterminate (the overlap must not fabricate one).
    assert_eq!(
        sniff_video_codec(&[0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00]),
        None
    );

    // Every byte of the `00 00 01` marker is load-bearing: a near-miss
    // that gets ANY one of the three bytes wrong must not be recognized.
    assert_eq!(
        sniff_video_codec(&[0x05, 0x00, 0x01, 0xB3]),
        None,
        "leading byte must be 0x00, not just any byte"
    );
    assert_eq!(
        sniff_video_codec(&[0x00, 0x05, 0x01, 0xB3]),
        None,
        "second byte must be 0x00, not just any byte"
    );
    assert_eq!(
        sniff_video_codec(&[0x00, 0xFF, 0x01, 0xB3]),
        None,
        "the middle byte of the marker must actually be checked, not skipped"
    );
}

#[test]
fn sniff_audio_codec_recognizes_eac3_syncword() {
    assert_eq!(
        sniff_audio_codec(&[0x00, 0x0B, 0x77, 0x12, 0x34]),
        Some(Codec::Ac3Plus)
    );
    assert_eq!(sniff_audio_codec(&[0x00, 0x01, 0x02, 0x03]), None);
    // Both syncword bytes are required together: a lone 0x0B with no 0x77
    // partner anywhere must not be recognized.
    assert_eq!(
        sniff_audio_codec(&[0x0B, 0x00, 0x0B, 0x01]),
        None,
        "0x0B alone (no 0x77 partner) is not the E-AC-3 syncword"
    );
    assert_eq!(sniff_audio_codec(&[0x77, 0x00, 0x77, 0x01]), None);
}

// ── EVO head probe → streams ──────────────────────────────────────────

/// A minimal bounded PES: `00 00 01 [id] [len:2] 80 00 00 [payload]`.
fn pes(stream_id: u8, payload: &[u8]) -> Vec<u8> {
    let mut v = vec![0x00, 0x00, 0x01, stream_id];
    let len = (3 + payload.len()) as u16; // flags1+flags2+hdl + payload
    v.extend_from_slice(&len.to_be_bytes());
    v.extend_from_slice(&[0x80, 0x00, 0x00]);
    v.extend_from_slice(payload);
    v
}

// Synthetic EVO: pack header, H.264 SPS+IDR video PES (0xE2), two DD+
// audio PES (sub-ids 0xC0/0xC1), then program-end.
fn synthetic_evo() -> Vec<u8> {
    let mut d = Vec::new();
    // MPEG-2 pack header (14 bytes, stuffing 0).
    d.extend_from_slice(&[
        0x00, 0x00, 0x01, 0xBA, 0x44, 0x00, 0x04, 0x00, 0x04, 0x01, 0x01, 0x89, 0xC3, 0xF8,
    ]);
    // Video PES on stream_id 0xE2 (a real disc's H.264 sub-id in the 0xE0-0xEF
    // range): SPS (type 7) + IDR (type 5) Annex-B.
    let video_es = [
        0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E, 0xAB, 0xCD, // SPS
        0x00, 0x00, 0x01, 0x65, 0x88, 0x00, // IDR slice
    ];
    d.extend_from_slice(&pes(0xE2, &video_es));
    // DD+ audio PES: sub-id + 4-byte sub-header (num_frames + ptr) folded in
    // — the demuxer strips 4 bytes, leaving the E-AC-3 syncword.
    for sub in [0xC0u8, 0xC1] {
        let audio_payload = [
            sub, 0x01, 0x00, 0x00, // sub-id + num_frames(1) + ptr(2)
            0x0B, 0x77, 0xDE, 0xAD, // E-AC-3 syncword + body
        ];
        d.extend_from_slice(&pes(0xBD, &audio_payload));
    }
    d.extend_from_slice(&[0x00, 0x00, 0x01, 0xB9]); // program end
    d
}

/// Build a UDF whose `HVDVD_TS/FEATURE.EVO` holds the given raw bytes.
fn make_hddvd_fs_with_evo(disc: &mut MemDisc, evo: &[u8]) -> crate::udf::UdfFs {
    let root = dir(
        "",
        10,
        vec![],
        vec![dir(
            "HVDVD_TS",
            20,
            vec![file_with("FEATURE.EVO", 100, 5000, evo.to_vec(), true)],
            vec![],
        )],
    );
    build_udf_skeleton(disc, 10);
    lay_dir(disc, &root);
    crate::udf::read_filesystem(disc).expect("fs")
}

// End-to-end: an .evo head with H.264 video + two DD+ audio PES yields a
// title with video on its own stream_id and both DD+ tracks on
// 0xBDC0/0xBDC1 — the non-empty streams the mux path needs.
#[test]
fn scan_hddvd_titles_probes_streams_from_evo_head() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_with_evo(&mut disc, &synthetic_evo());
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 1);
    let t = &titles[0];

    let video: Vec<_> = t
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Video(v) => Some(v),
            _ => None,
        })
        .collect();
    assert_eq!(video.len(), 1, "one video track probed");
    assert_eq!(video[0].codec, Codec::H264, "SPS sniffed as H.264");
    assert_eq!(
        video[0].pid, 0xE2,
        "video is listed under its own stream_id"
    );

    let audio: Vec<_> = t
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Audio(a) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(audio.len(), 2, "both DD+ sub-streams probed");
    assert!(audio.iter().all(|a| a.codec == Codec::Ac3Plus));
    let pids: Vec<u16> = audio.iter().map(|a| a.pid).collect();
    assert_eq!(pids, vec![0xBDC0, 0xBDC1], "DD+ PIDs 0xBDC0/0xBDC1");
}

/// A clip whose head carries no recognizable stream (unreadable /
/// ciphertext) leaves `streams` empty rather than fabricating one — the
/// title still enumerates (extents are real).
#[test]
fn scan_hddvd_titles_empty_streams_when_head_unrecognized() {
    let mut disc = MemDisc::new();
    // 4 KiB of junk with no PS start codes.
    let junk = vec![0x55u8; 4096];
    let udf = make_hddvd_fs_with_evo(&mut disc, &junk);
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 1);
    assert!(
        titles[0].streams.is_empty(),
        "no recognizable stream → empty, not fabricated"
    );
}

// A PES on the HD-DVD extended-stream-id (0xFD) with the given
// stream_id_extension in a minimal PES extension — the shape a real
// VC-1 video PES uses (ext 0x55).
fn pes_extended(stream_id_extension: u8, payload: &[u8]) -> Vec<u8> {
    let mut v = vec![0x00, 0x00, 0x01, 0xFD];
    let opt = [0x01u8, 0x81, stream_id_extension];
    let len = (3 + opt.len() + payload.len()) as u16; // flags1+flags2+hdl + opt + payload
    v.extend_from_slice(&len.to_be_bytes());
    v.extend_from_slice(&[0x80, 0x01, opt.len() as u8]);
    v.extend_from_slice(&opt);
    v.extend_from_slice(payload);
    v
}

/// Synthetic EVO carrying VC-1 video on the extended-stream-id 0xFD (ext
/// 0x55), as a real retail HD-DVD title does, plus one DD+ audio PES.
fn synthetic_evo_vc1() -> Vec<u8> {
    let mut d = Vec::new();
    d.extend_from_slice(&[
        0x00, 0x00, 0x01, 0xBA, 0x44, 0x00, 0x04, 0x00, 0x04, 0x01, 0x01, 0x89, 0xC3, 0xF8,
    ]);
    // VC-1 sequence header (00 00 01 0F) + a frame BDU (00 00 01 0D).
    let video_es = [
        0x00, 0x00, 0x01, 0x0F, 0xC5, 0x00, 0x00, // sequence header BDU
        0x00, 0x00, 0x01, 0x0D, 0x12, 0x34, // frame BDU
    ];
    d.extend_from_slice(&pes_extended(0x55, &video_es));
    let audio_payload = [0xC0u8, 0x01, 0x00, 0x00, 0x0B, 0x77, 0xDE, 0xAD];
    d.extend_from_slice(&pes(0xBD, &audio_payload));
    d.extend_from_slice(&[0x00, 0x00, 0x01, 0xB9]);
    d
}

/// Build a bare PsPacket for the collect_es routing test.
fn ps_pkt(stream_id: u8, sub: Option<u8>, data: Vec<u8>) -> crate::mux::ps::PsPacket {
    crate::mux::ps::PsPacket {
        stream_id,
        sub_stream_id: sub,
        pts: None,
        dts: None,
        data,
        source: None,
    }
}

#[test]
fn collect_es_routes_only_vc1_0xfd_to_video() {
    use crate::mux::ps::hddvd_extended_pid;
    // The 0xFD guard: only VC-1 (ext 0x55) is video. An HD-audio 0xFD
    // sub-stream (e.g. 0x72) arriving FIRST must not open a video sample,
    // else the real video track is lost.
    let mut videos = BTreeMap::new();
    let mut audio = BTreeMap::new();
    // Audio-on-0xFD (ext 0x72) first — must be ignored by the video path.
    collect_es(
        &ps_pkt(0xFD, Some(0x72), vec![0xAA; 32]),
        &mut videos,
        &mut audio,
    );
    // The VC-1 sub video (ext 0x56) is not the main video either.
    collect_es(
        &ps_pkt(0xFD, Some(0x56), vec![0xCC; 32]),
        &mut videos,
        &mut audio,
    );
    assert!(
        videos.is_empty(),
        "0xFD audio sub-stream not routed to video"
    );
    // Then the real VC-1 video (ext 0x55).
    collect_es(
        &ps_pkt(0xFD, Some(0x55), vec![0xBB; 32]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(
        videos.keys().copied().collect::<Vec<u16>>(),
        [hddvd_extended_pid(0x55)],
        "the sample is keyed by the VC-1 0xFD sub-stream (0xFD55)"
    );
    assert_eq!(
        videos[&0xFD55].es.len(),
        32,
        "VC-1 0xFD payload accumulated as video"
    );
}

/// End-to-end: an `.evo` whose video rides the extended-stream-id 0xFD yields
/// a VC-1 video track routed to `0xFD00 | ext` (0xFD55) — the PID the demuxer
/// derives from the same stream_id_extension, so mux-time routing lines up.
#[test]
fn scan_hddvd_titles_probes_vc1_on_extended_stream_id() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_with_evo(&mut disc, &synthetic_evo_vc1());
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    assert_eq!(titles.len(), 1);

    let video: Vec<_> = titles[0]
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Video(v) => Some(v),
            _ => None,
        })
        .collect();
    assert_eq!(video.len(), 1, "one video track probed");
    assert_eq!(video[0].codec, Codec::Vc1, "VC-1 sequence header sniffed");
    assert_eq!(
        video[0].pid,
        crate::mux::ps::hddvd_extended_pid(0x55),
        "VC-1 routes to the extended-stream-id PID 0xFD55"
    );
}

// Many XPL titles naming one clip must cost ONE probe (the XPL path's memo).
#[test]
fn compose_xpl_titles_probes_once_for_titles_sharing_a_clip() {
    const TITLES: usize = 64;
    let mut xpl = String::from(r#"<?xml version="1.0"?><Playlist><TitleSet>"#);
    for _ in 0..TITLES {
        xpl.push_str(r#"<Title><PrimaryAudioVideoClip src="A.EVO"/></Title>"#);
    }
    xpl.push_str("</TitleSet></Playlist>");
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_xpl(&mut disc, &[("A.EVO", 4, 5000)], xpl.as_bytes());
    let mut counter = ProbeCounter::new(disc, vec![PART_START + 5000]);
    let titles = scan_hddvd_titles(&mut counter, &udf).expect("scan");
    assert_eq!(titles.len(), TITLES, "every XPL title is composed");
    assert_eq!(counter.hits[0], 1, "one probe for {TITLES} titles");
}

// ── EVO_ES_SAMPLE_CAP / collect_es capping ─────────────────────────────

/// The documented sample cap is 128 KiB, i.e. `128 * 1024`.
#[test]
fn evo_es_sample_cap_is_128_kib() {
    assert_eq!(EVO_ES_SAMPLE_CAP, 128 * 1024);
}

/// Plain-video-range (`0xE0..=0xEF`) samples stop growing once the buffer
/// has reached the cap — a subsequent packet must not push it past.
#[test]
fn collect_es_caps_video_sample_at_the_length_cap() {
    use crate::consts::pes_stream_id::VIDEO;
    let mut videos = BTreeMap::new();
    let mut audio = BTreeMap::new();
    collect_es(
        &ps_pkt(VIDEO, None, vec![0xAA; EVO_ES_SAMPLE_CAP]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(videos[&0xE0].es.len(), EVO_ES_SAMPLE_CAP);
    collect_es(
        &ps_pkt(VIDEO, None, vec![0xBB; 16]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(
        videos[&0xE0].es.len(),
        EVO_ES_SAMPLE_CAP,
        "no further growth once at the cap"
    );
}

/// The VC-1 extended-stream-id (0xFD, ext 0x55) video branch has its own
/// cap check; it must behave identically to the plain-video branch.
#[test]
fn collect_es_caps_vc1_video_sample_at_the_length_cap() {
    let mut videos = BTreeMap::new();
    let mut audio = BTreeMap::new();
    collect_es(
        &ps_pkt(0xFD, Some(0x55), vec![0xAA; EVO_ES_SAMPLE_CAP]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(videos[&0xFD55].es.len(), EVO_ES_SAMPLE_CAP);
    collect_es(
        &ps_pkt(0xFD, Some(0x55), vec![0xBB; 16]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(
        videos[&0xFD55].es.len(),
        EVO_ES_SAMPLE_CAP,
        "no further growth once at the cap (VC-1 0xFD branch)"
    );
}

/// The per-sub-id audio branch has its own cap check; same requirement.
#[test]
fn collect_es_caps_audio_sample_at_the_length_cap() {
    use crate::consts::pes_stream_id::PRIVATE_STREAM_1;
    let mut videos = BTreeMap::new();
    let mut audio = BTreeMap::new();
    collect_es(
        &ps_pkt(PRIVATE_STREAM_1, Some(0xC0), vec![0xAA; EVO_ES_SAMPLE_CAP]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(audio[&0xC0].len(), EVO_ES_SAMPLE_CAP);
    collect_es(
        &ps_pkt(PRIVATE_STREAM_1, Some(0xC0), vec![0xBB; 16]),
        &mut videos,
        &mut audio,
    );
    assert_eq!(
        audio[&0xC0].len(),
        EVO_ES_SAMPLE_CAP,
        "no further growth once at the cap (audio branch)"
    );
}

// ── audit b03-hddvd fixes ──

#[test]
fn probe_cache_shares_titles_with_the_same_probed_head() {
    let ext = |l, n| parts::extent(l, n);
    let mut counter = ProbeCounter::new(MemDisc::new(), vec![1000]);
    let mut cache = EvoProbeCache::default();
    // Both extent lists are identical over the first EVO_PROBE_SECTORS.
    let a = [ext(1000, EVO_PROBE_SECTORS), ext(5000, 10)];
    let b = [ext(1000, EVO_PROBE_SECTORS), ext(6000, 10)];
    cache.streams(&mut counter, &a).expect("a");
    cache.streams(&mut counter, &b).expect("b");
    assert_eq!(counter.hits[0], 1, "same probed head must cost one probe");
}

// Fails every read with the error `mk` builds.
struct FailReader(fn() -> crate::error::Error);

impl SectorSource for FailReader {
    fn read_sectors(
        &mut self,
        _lba: u32,
        _count: u16,
        _buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        Err((self.0)())
    }
}

fn disc_read_err() -> crate::error::Error {
    crate::error::Error::DiscRead {
        sector: 0,
        status: None,
        sense: None,
    }
}

#[test]
fn probe_evo_streams_logs_a_read_failure_and_keeps_going_without_streams() {
    let mut bad = FailReader(disc_read_err);
    let ext = parts::extent(777, 4);
    let (streams, events) = crate::testlog::capture(|| {
        probe_evo_streams(&mut bad, std::slice::from_ref(&ext)).expect("probe")
    });
    assert!(streams.is_empty());
    let line = events
        .iter()
        .find(|e| e.target == "freemkv::disc" && e.field("lba") == Some("777"))
        .unwrap_or_else(|| panic!("probe failure must be logged; got {events:?}"));
    assert_eq!(line.level, tracing::Level::WARN);
    assert_eq!(
        line.field("code"),
        Some(disc_read_err().code().to_string().as_str()),
        "{line:?}"
    );
}

// A Stop is never a probe failure: it surfaces, whether the drive reports it or the
// token is already raised.
#[test]
fn probe_evo_streams_surfaces_a_stop() {
    let ext = parts::extent(777, 4);
    let mut halted = FailReader(|| crate::error::Error::Halted);
    assert!(matches!(
        probe_evo_streams(&mut halted, std::slice::from_ref(&ext)),
        Err(crate::error::Error::Halted)
    ));
    let halt = crate::halt::Halt::new();
    halt.cancel();
    let mut counter = ProbeCounter::new(MemDisc::new(), vec![777]);
    assert!(matches!(
        probe_evo_streams(
            &mut ScanReads::new(&mut counter).with_halt(Some(&halt)),
            std::slice::from_ref(&ext)
        ),
        Err(crate::error::Error::Halted)
    ));
    assert_eq!(counter.sectors_read, 0, "a raised token reads nothing");
}

// A cancelled probe is not memoised as "no streams": the next title sharing the
// extents probes again.
#[test]
fn probe_cache_does_not_memoise_a_stop() {
    let ext = [parts::extent(777, 4)];
    let mut cache = EvoProbeCache::default();
    let mut halted = FailReader(|| crate::error::Error::Halted);
    assert!(matches!(
        cache.streams(&mut halted, &ext),
        Err(crate::error::Error::Halted)
    ));
    let mut counter = ProbeCounter::new(MemDisc::new(), vec![777]);
    cache.streams(&mut counter, &ext).expect("probe");
    assert_eq!(counter.hits[0], 1, "the extents are probed again");
}

// ── probe_evo_streams: sector-cursor bookkeeping ───────────────────────

// A zero-sector extent must be skipped outright, never entering the read
// loop (a `left >= 0` tautology would spin forever: nothing would advance).
#[test]
fn probe_evo_streams_skips_a_zero_sector_extent_without_reading() {
    let extent = parts::extent(500_000, 0);
    let mut src = ProbeCounter::new(MemDisc::new(), vec![500_000]);
    let streams = probe_evo_streams(&mut src, std::slice::from_ref(&extent)).expect("probe");
    assert!(streams.is_empty(), "a zero-sector extent yields no streams");
    assert_eq!(src.hits[0], 0, "nothing to read");
}

/// The read cursor must advance FORWARD by each chunk's sector count, not
/// backward — real content living only in the second 512-sector (1 MiB)
/// chunk must be reached.
#[test]
fn probe_evo_streams_advances_lba_forward_across_chunk_reads() {
    let mut disc = MemDisc::new();
    let start_lba = 100_000u32;
    // First chunk (512 sectors): inert filler, no start codes.
    disc.put_bytes(start_lba, &vec![0x55u8; 512 * 2048]);
    // Second chunk: the real EVO content (H.264 video PES).
    let evo = synthetic_evo();
    disc.put_bytes(start_lba + 512, &evo);
    let extent = parts::extent(start_lba, 512 + (evo.len() as u32).div_ceil(2048));

    let streams = probe_evo_streams(&mut disc, std::slice::from_ref(&extent)).expect("probe");
    let has_h264 = streams
        .iter()
        .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264));
    assert!(
        has_h264,
        "the second 1 MiB chunk must be read from the correct (forward) LBA"
    );
}

/// The read loop must stop at the extent's DECLARED `sector_count` — data
/// living just past it must never be read (a buffer over-read past the
/// caller-supplied extent bound, on untrusted disc-layout input).
#[test]
fn probe_evo_streams_stops_reading_at_the_extents_declared_sector_count() {
    let mut disc = MemDisc::new();
    let start_lba = 200_000u32;
    let declared_sectors = 4u32;
    disc.put_bytes(start_lba, &vec![0x55u8; declared_sectors as usize * 2048]);
    // Real H.264 PES data placed just PAST the declared extent — must
    // never be read.
    let evo = synthetic_evo();
    disc.put_bytes(start_lba + declared_sectors, &evo);
    let extent = parts::extent(start_lba, declared_sectors);

    let streams = probe_evo_streams(&mut disc, std::slice::from_ref(&extent)).expect("probe");
    let has_h264 = streams
        .iter()
        .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264));
    assert!(
        !has_h264,
        "must not read past the extent's declared sector_count"
    );
}

/// The total read budget (`EVO_PROBE_SECTORS`) must be enforced ACROSS
/// extents, not just within one — once it is exhausted by an earlier
/// extent, a later extent in the same probe must not be read at all.
#[test]
fn probe_evo_streams_caps_total_reads_across_extents_at_evo_probe_sectors() {
    let mut disc = MemDisc::new();
    let first_lba = 300_000u32;
    disc.put_bytes(first_lba, &vec![0x55u8; EVO_PROBE_SECTORS as usize * 2048]);
    // A second extent, following the first in the extents list: once the
    // whole EVO_PROBE_SECTORS budget is spent on the first, this must
    // never be reached.
    let second_lba = first_lba + EVO_PROBE_SECTORS;
    let evo = synthetic_evo();
    disc.put_bytes(second_lba, &evo);

    let extents = vec![
        parts::extent(first_lba, EVO_PROBE_SECTORS),
        parts::extent(second_lba, 10),
    ];
    let streams = probe_evo_streams(&mut disc, &extents).expect("probe");
    let has_h264 = streams
        .iter()
        .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264));
    assert!(
        !has_h264,
        "must not read past the total EVO_PROBE_SECTORS budget across extents"
    );
}

// clip-name fallback probe amplification: counts reads STARTing at each
// watched LBA plus sectors pulled. A probe's first read is always at the
// clip's first extent LBA, so the hit count IS the number of passes.
struct ProbeCounter {
    inner: MemDisc,
    watch: Vec<u32>,
    hits: Vec<u32>,
    sectors_read: u64,
}

impl ProbeCounter {
    fn new(inner: MemDisc, watch: Vec<u32>) -> Self {
        let hits = vec![0; watch.len()];
        Self {
            inner,
            watch,
            hits,
            sectors_read: 0,
        }
    }
}

impl SectorSource for ProbeCounter {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        if let Some(i) = self.watch.iter().position(|w| *w == lba) {
            self.hits[i] += 1;
        }
        self.sectors_read += count as u64;
        self.inner.read_sectors(lba, count, buf, recovery)
    }
}

// THE THIRD AMPLIFICATION AXIS: the clip-name FALLBACK (reached by omitting /ADV_OBJ) emits
// one title per directory entry; many entries resolving to the SAME extents must cost ONE
// probe.
#[test]
fn scan_hddvd_titles_probes_once_for_entries_resolving_to_identical_extents() {
    const ENTRIES: usize = 512;
    const SHARED_ICB: u32 = 100;
    const SHARED_DATA: u32 = 5000;

    let mut disc = MemDisc::new();
    // Every FID names a different file and points at the SAME File Entry.
    let specs: Vec<_> = (0..ENTRIES)
        .map(|i| {
            file(
                &format!("C{i:04}.EVO"),
                SHARED_ICB,
                SHARED_DATA,
                4 * 2048,
                true,
            )
        })
        .collect();
    lay_hddvd_clips(&mut disc, specs);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    let probe_lba = PART_START + SHARED_DATA;
    let mut counter = ProbeCounter::new(disc, vec![probe_lba]);
    let titles = scan_hddvd_titles(&mut counter, &udf).expect("scan");

    assert_eq!(
        counter.hits[0], 1,
        "{ENTRIES} directory entries all resolving to the SAME extents must \
             cost ONE probe_evo_streams pass, not one per entry; got {} probes",
        counter.hits[0]
    );
    // And the whole scan's read volume stays bounded — the real currency
    // here is drive time, not title count.
    assert!(
        counter.sectors_read < 4 * ENTRIES as u64,
        "total sectors read must not scale with the entry count, got {}",
        counter.sectors_read
    );
    assert!(!titles.is_empty(), "the clips still enumerate");
}

// The clip cap and the per-probe read budget are ONE bound, not two: only their PRODUCT
// (worst-case drive time) is meaningful, capped at 8 GiB.
#[test]
fn the_clip_cap_and_probe_budget_bound_a_scans_worst_case_read_volume() {
    const CEILING_BYTES: u64 = 8 * 1024 * 1024 * 1024;
    let budget =
        |cap: usize| cap as u64 * u64::from(EVO_PROBE_SECTORS) * crate::consts::SECTOR_BYTES as u64;
    // Both paths pay one probe per item, and a crafted disc reaches
    // either: the directory fallback when `/ADV_OBJ` is omitted, the
    // playlist path when present. Capping only one moves the amplification.
    for (name, cap) in [
        ("MAX_HDDVD_CLIPS", MAX_HDDVD_CLIPS),
        ("MAX_XPL_TITLES", titles::MAX_XPL_TITLES),
    ] {
        let worst_case = budget(cap);
        assert!(
            worst_case <= CEILING_BYTES,
            "{name} ({cap}) x EVO_PROBE_SECTORS ({EVO_PROBE_SECTORS}) = \
                 {worst_case} bytes of probe reads, over the {CEILING_BYTES}-byte \
                 ceiling a scan can absorb"
        );
    }
}

// CONTROL: memoization must not silently collapse DISTINCT clips — each title must keep the
// streams of ITS OWN clip.
#[test]
fn scan_hddvd_titles_still_probes_each_distinct_clip() {
    let mut disc = MemDisc::new();
    let evo = synthetic_evo();
    let junk = vec![0x55u8; 4 * 2048];
    let (a_data, b_data, c_data) = (5000u32, 6000u32, 7000u32);
    lay_hddvd_clips(
        &mut disc,
        vec![
            file_with("A_REAL.EVO", 100, a_data, evo.clone(), true),
            file_with("B_JUNK.EVO", 101, b_data, junk, true),
            file_with("C_REAL.EVO", 102, c_data, evo, true),
        ],
    );
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    let watch = vec![
        PART_START + a_data,
        PART_START + b_data,
        PART_START + c_data,
    ];
    let mut counter = ProbeCounter::new(disc, watch);
    let titles = scan_hddvd_titles(&mut counter, &udf).expect("scan");

    assert_eq!(
        titles.len(),
        3,
        "every distinct clip still resolves a title"
    );

    // The substantive assertion first: each title carries the streams of ITS
    // OWN clip. This is what a wrong memo key actually costs.
    let by_name = |n: &str| titles.iter().find(|t| t.playlist == n).expect(n);
    assert!(
        by_name("A_REAL.EVO")
            .streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "the real clip keeps its own probed streams"
    );
    assert!(
        by_name("B_JUNK.EVO").streams.is_empty(),
        "the unrecognizable clip must NOT inherit another clip's streams"
    );
    assert!(
        by_name("C_REAL.EVO")
            .streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "a third distinct clip is probed on its own extents"
    );

    assert_eq!(
        counter.hits,
        vec![1, 1, 1],
        "each DISTINCT clip is still probed exactly once"
    );
}

// Under anything the titles are made of (the disc's playlist, the clip order, a clip's File
// Entry, the clip head its streams are found in) a sector that hangs the drive is damage, and
// the scan goes on. A bus that dies there, or a Stop, ends it.
#[test]
fn a_hanging_title_source_is_damage_and_a_dead_bus_ends_the_scan() {
    use crate::error::Error;
    let playlist_disc = || {
        let mut disc = MemDisc::new();
        let evos = [("FEATURE_1.EVO", 2000, 5000), ("FEATURE_2.EVO", 1800, 9000)];
        let udf = make_hddvd_fs_xpl(&mut disc, &evos, SYNTH_XPL.as_bytes());
        (disc, udf)
    };
    let vti_disc = || {
        let mut disc = MemDisc::new();
        let files = vec![
            file("FEATURE_1.EVO", 100, 5000, 2000 * 2048, true),
            file_with("HV000I01.VTI", 102, 3900, vec![0u8; 64], false),
        ];
        lay_hddvd_clips(&mut disc, files);
        let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
        (disc, udf)
    };
    type Fixture<'a> = &'a dyn Fn() -> (MemDisc, crate::udf::UdfFs);
    let cases: [(&str, Fixture<'_>, u32); 4] = [
        ("playlist", &playlist_disc, 4000),
        ("File Entry", &playlist_disc, 100),
        ("clip head", &playlist_disc, 5000),
        ("clip order", &vti_disc, 3900),
    ];
    for (what, fixture, lba) in cases {
        let scan = |fault: fn() -> Error, sectors: u32, after: AfterFault| {
            let (disc, udf) = fixture();
            let mut src = FaultyDisc::new(disc, &[PART_START + lba], fault, sectors).after(after);
            let opts = crate::disc::ScanOptions::default();
            Disc::scan_fs(&mut src, 500_000, &opts, udf).map(|d| d.titles.len())
        };
        for fault in BUS_FAULTS {
            let r = scan(fault, 0, AfterFault::SameSectors);
            assert!(matches!(r, Ok(n) if n > 0), "{what}: {r:?}");
            let r = scan(fault, 0, AfterFault::Dead);
            assert!(
                matches!(&r, Err(e) if e.code() == fault().code()),
                "{what}: {r:?}"
            );
        }
        let r = scan(|| Error::Halted, 0, AfterFault::SameSectors);
        assert!(matches!(r, Err(Error::Halted)), "{what}: {r:?}");
        let same = AfterFault::SameSectors;
        assert!(scan(bad_sector, 0, same).is_ok(), "{what}: a bad sector");
        let image = scan(failed_read_call, 500_000, same);
        assert!(image.is_ok(), "{what}: an image");
    }
}

// One timeout under the clip head must not cost the clip its tracks, whether the head is one
// sector or a large read.
#[test]
fn one_timeout_under_a_clip_head_loses_no_track() {
    let tracks = |sectors: usize, at: &[u32]| {
        let mut disc = MemDisc::new();
        let mut evo = synthetic_evo();
        evo.resize(sectors * crate::consts::SECTOR_BYTES, 0);
        let udf = make_hddvd_fs_with_evo(&mut disc, &evo);
        let mut src = FaultyDisc::new(disc, at, timed_out, 0).after(AfterFault::Clears);
        let opts = crate::disc::ScanOptions::default();
        let disc = Disc::scan_fs(&mut src, 500_000, &opts, udf).expect("scan");
        disc.titles[0].streams.len()
    };
    for sectors in [1, 4] {
        let healthy = tracks(sectors, &[]);
        assert!(healthy > 0);
        assert_eq!(tracks(sectors, &[PART_START + 5000]), healthy, "{sectors}");
    }
}

#[test]
fn an_unreadable_chunk_does_not_end_the_evo_probe() {
    let mut disc = MemDisc::new();
    disc.put_bytes(100_000 + 512, &synthetic_evo());
    let mut src = FaultyDisc::new(disc, &[100_000], bad_sector, 0);
    let ext = [parts::extent(100_000, 1024)];
    let streams = probe_evo_streams(&mut src, &ext).expect("probe");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "{streams:?}"
    );
}

#[test]
fn an_unsupported_audio_stream_is_reported() {
    let mut evo = synthetic_evo();
    let end = evo.split_off(evo.len() - 4);
    evo.extend_from_slice(&pes(0xBD, &[0x88, 1, 0, 0, 0x7F, 0xFE, 0x80, 0x01]));
    evo.extend_from_slice(&end);
    let mut disc = MemDisc::new();
    disc.put_bytes(100_000, &evo);
    let ext = [parts::extent(100_000, 1)];
    let (streams, events) =
        crate::testlog::capture(|| probe_evo_streams(&mut disc, &ext).expect("probe"));
    assert_eq!(streams.len(), 3, "{streams:?}");
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.field("streams").is_some_and(|s| s.contains("bd:88"))),
        "{events:?}"
    );
}

// With the largest EVO unread the "clear" answer rests on the small ones: it stands, and
// the log says so.
#[test]
fn a_clear_verdict_without_the_largest_evo_is_logged() {
    let verdict = |at: &[u32]| {
        let mut disc = MemDisc::new();
        let udf = make_hddvd_fs(
            &mut disc,
            &[("FEATURE_1.EVO", 300, 5000), ("TRAILER.EVO", 60, 12000)],
        );
        put_video_packs(&mut disc, PART_START + 5000, 300, false);
        put_video_packs(&mut disc, PART_START + 12000, 60, false);
        let mut src = FaultyDisc::new(disc, at, bad_sector, 0);
        let (clear, events) = crate::testlog::capture(|| {
            hddvd_content_scrambled(&mut src, &udf, 0).expect("verdict")
        });
        let warned = events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.target == "freemkv::disc");
        (clear, warned)
    };
    assert_eq!(verdict(&[]), (Some(false), false));
    let windows = [PART_START + 5000 + 100, PART_START + 5000 + 200];
    // A further window of the largest one reads.
    assert_eq!(verdict(&windows), (Some(false), false));
    let all: Vec<u32> = (PART_START + 5000..PART_START + 5300).collect();
    assert_eq!(verdict(&all), (Some(false), true));
}

#[test]
fn a_playlist_title_carries_its_probed_streams() {
    let xpl = r#"<Playlist><TitleSet><Title titleNumber="1">
        <PrimaryAudioVideoClip src="A.EVO"/></Title></TitleSet></Playlist>"#;
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs_xpl(&mut disc, &[("A.EVO", 4, 5000)], xpl.as_bytes());
    disc.put_bytes(PART_START + 5000, &synthetic_evo());
    let titles = scan_hddvd_titles(&mut disc, &udf).expect("scan");
    let video: Vec<Codec> = titles[0].video_streams().map(|v| v.codec).collect();
    let audio: Vec<u16> = titles[0].audio_streams().map(|a| a.pid).collect();
    assert_eq!(video, [Codec::H264]);
    assert_eq!(audio, [0xBDC0, 0xBDC1]);
}

#[test]
fn streams_before_a_failing_chunk_are_kept() {
    let mut disc = MemDisc::new();
    disc.put_bytes(100_000, &synthetic_evo());
    let bad = [100_512, 101_024, 101_536];
    let mut src = FaultyDisc::new(disc, &bad, bad_sector, 0);
    let ext = [parts::extent(100_000, 2048)];
    let streams = probe_evo_streams(&mut src, &ext).expect("probe");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "{streams:?}"
    );
}

#[test]
fn collect_es_takes_only_dd_plus_sub_streams() {
    let (mut videos, mut audio) = (BTreeMap::new(), BTreeMap::new());
    collect_es(
        &ps_pkt(0xBD, Some(0x80), vec![0x0B, 0x77]),
        &mut videos,
        &mut audio,
    );
    assert!(audio.is_empty());
}

#[test]
fn sniff_video_codec_tells_mpeg2_slices_from_a_vc1_header() {
    let codes = |c: &[u8]| {
        c.iter()
            .flat_map(|&c| [0, 0, 1, c, 0x55])
            .collect::<Vec<u8>>()
    };
    let rows: Vec<u8> = (0x0E..=0x44).collect();
    assert_eq!(sniff_video_codec(&codes(&rows)), Some(Codec::Mpeg2));
    assert_eq!(sniff_video_codec(&codes(&[0x0E, 0x0F])), None);
    assert_eq!(
        sniff_video_codec(&codes(&[0x0F, 0x0E, 0x0D])),
        Some(Codec::Vc1)
    );
}

#[test]
fn a_video_header_after_an_unreadable_head_is_found() {
    let mut evo = synthetic_evo()[..14].to_vec();
    for _ in 0..3 {
        evo.extend_from_slice(&pes(0xE2, &[0x5A; 60_000]));
    }
    evo.extend_from_slice(&synthetic_evo());
    let mut disc = MemDisc::new();
    disc.put_bytes(100_000 + 512, &evo);
    let mut src = FaultyDisc::new(disc, &[100_000], bad_sector, 0);
    let ext = [parts::extent(100_000, 1024)];
    let streams = probe_evo_streams(&mut src, &ext).expect("probe");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "{streams:?}"
    );
}

#[test]
fn the_video_with_the_most_data_is_the_main_one() {
    // An H.264 SPS, then `n` bytes of body.
    let h264 = |n: usize| {
        let mut es = vec![0, 0, 1, 0x67, 0x42, 0x00, 0x1E, 0xAB, 0xCD];
        es.resize(es.len() + n, 0x5A);
        es
    };
    // Packets in order, the main video's PID, the id warned as left out.
    let cases = [
        (vec![(0xE1, h264(10)), (0xE0, h264(5_000))], 0xE0, "e1:00"),
        (vec![(0xE0, h264(10)), (0xE2, h264(5_000))], 0xE2, "e0:00"),
        (vec![(0xE1, h264(100)), (0xE0, h264(100))], 0xE0, "e1:00"),
        (
            vec![(0xE3, vec![0x5A; 5_000]), (0xE0, h264(10))],
            0xE0,
            "e3:00",
        ),
    ];
    for (packets, pid, left_out) in cases {
        let mut evo = synthetic_evo()[..14].to_vec();
        for (id, es) in &packets {
            evo.extend_from_slice(&pes(*id, es));
        }
        evo.extend_from_slice(&[0x00, 0x00, 0x01, 0xB9]);
        let mut disc = MemDisc::new();
        disc.put_bytes(100_000, &evo);
        let ext = [parts::extent(100_000, evo.len().div_ceil(2048) as u32)];
        let (streams, events) =
            crate::testlog::capture(|| probe_evo_streams(&mut disc, &ext).expect("probe"));
        let videos: Vec<_> = streams
            .iter()
            .filter_map(|s| match s {
                Stream::Video(v) => Some((v.pid, v.codec)),
                _ => None,
            })
            .collect();
        assert_eq!(videos, [(pid, Codec::H264)], "{left_out}");
        assert!(
            events.iter().any(|e| e.level == tracing::Level::WARN
                && e.field("streams").is_some_and(|s| s.contains(left_out))),
            "{left_out}: {events:?}"
        );
    }
}

#[test]
fn a_short_read_of_a_clip_head_skips_nothing() {
    struct AtMostThree(MemDisc);
    impl SectorSource for AtMostThree {
        fn read_sectors(
            &mut self,
            lba: u32,
            count: u16,
            buf: &mut [u8],
            recovery: bool,
        ) -> crate::error::Result<usize> {
            self.0.read_sectors(lba, count.min(3), buf, recovery)
        }
    }
    let mut disc = MemDisc::new();
    disc.put_bytes(0, &vec![0x55; 4 * 2048]);
    disc.put_bytes(4, &synthetic_evo());
    let ext = [parts::extent(0, 8)];
    let streams = probe_evo_streams(&mut AtMostThree(disc), &ext).expect("probe");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "{streams:?}"
    );
}

#[test]
fn an_unsupported_subpicture_is_reported() {
    let mut evo = synthetic_evo();
    let end = evo.split_off(evo.len() - 4);
    evo.extend_from_slice(&pes(0xBD, &[0x20, 1, 0, 0, 0x7F, 0xFE, 0x80, 0x01]));
    evo.extend_from_slice(&end);
    let mut disc = MemDisc::new();
    disc.put_bytes(100_000, &evo);
    let ext = [parts::extent(100_000, 1)];
    let (_, events) =
        crate::testlog::capture(|| probe_evo_streams(&mut disc, &ext).expect("probe"));
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.field("streams").is_some_and(|s| s.contains("bd:20"))),
        "{events:?}"
    );
}

// `count` video packs from absolute sector `lba`.
fn put_video_packs(disc: &mut MemDisc, lba: u32, count: u32, scrambled: bool) {
    for i in 0..count {
        let mut pack = crate::aacs::test_util::video_pack(i as u8);
        if scrambled {
            pack[20] |= 0x10;
        }
        disc.put_bytes(lba + i, &pack);
    }
}

// The verdict on a 300-sector feature with `count` packs at its head and zeros behind.
fn head_only_verdict(count: u32, scrambled: bool) -> Option<bool> {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(&mut disc, &[("FEATURE_1.EVO", 300, 5000)]);
    put_video_packs(&mut disc, PART_START + 5000, count, scrambled);
    hddvd_content_scrambled(&mut disc, &udf, 0).expect("verdict")
}

// A root folder whose File Entry cannot be read may hold the keys: scrambled packs then keep the
// disc encrypted.
#[test]
fn a_damaged_key_folder_does_not_pass_a_scrambled_hd_dvd_as_clear() {
    let scan = |scrambled: bool| {
        let dir = |name: &str, icb_lba: u32, files| {
            crate::udf::fixture::dir(name, icb_lba, files, vec![])
        };
        let evo = file("FEATURE_1.EVO", 100, 5000, 300 * 2048, true);
        let keys = file_with("MKBROM.AACS", 101, 6000, vec![1; 2048], true);
        let root = crate::udf::fixture::dir(
            "",
            10,
            vec![],
            vec![dir("HVDVD_TS", 20, vec![evo]), dir("ANY!", 30, vec![keys])],
        );
        let mut disc = volume(&root);
        put_video_packs(&mut disc, PART_START + 5000, 100, scrambled);
        let mut src = FaultyDisc::new(disc, &[PART_START + 30], bad_sector, 0);
        Disc::scan_image(&mut src, 500_000, &crate::disc::ScanOptions::default()).expect("scan")
    };
    assert!(scan(true).encrypted);
    assert!(!scan(false).encrypted);
}

// The feature's own File Entry cannot be read: a clear trailer does not make the disc clear.
#[test]
fn a_clear_trailer_does_not_speak_for_a_feature_that_cannot_be_read() {
    let scan = |bad: &[u32], scrambled: bool| {
        let dir = |name: &str, icb_lba: u32, files| {
            crate::udf::fixture::dir(name, icb_lba, files, vec![])
        };
        let evos = vec![
            file("FEATURE_1.EVO", 100, 5000, 300 * 2048, true),
            file("TRAILER.EVO", 102, 8000, 300 * 2048, true),
        ];
        let keys = file_with("MKBROM.AACS", 101, 6000, vec![1; 2048], true);
        let root = crate::udf::fixture::dir(
            "",
            10,
            vec![],
            vec![dir("HVDVD_TS", 20, evos), dir("ANY!", 30, vec![keys])],
        );
        let mut disc = volume(&root);
        put_video_packs(&mut disc, PART_START + 5000, 100, scrambled);
        put_video_packs(&mut disc, PART_START + 8000, 100, false);
        let mut src = FaultyDisc::new(disc, bad, bad_sector, 0);
        Disc::scan_image(&mut src, 500_000, &crate::disc::ScanOptions::default()).expect("scan")
    };
    assert!(scan(&[PART_START + 100], true).encrypted);
    assert!(!scan(&[], false).encrypted);
}

#[test]
fn blank_windows_do_not_call_an_hd_dvd_clear() {
    assert_eq!(head_only_verdict(100, true), Some(true));
    assert_eq!(head_only_verdict(10, true), Some(true));
}

#[test]
fn an_hd_dvd_of_blank_windows_gives_no_verdict() {
    assert_eq!(head_only_verdict(0, false), None);
}

#[test]
fn the_other_evos_are_tried_when_the_largest_are_blank() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(
        &mut disc,
        &[
            ("FEATURE_1.EVO", 300, 5000),
            ("FEATURE_2.EVO", 200, 8000),
            ("FEATURE_3.EVO", 150, 10000),
            ("TRAILER.EVO", 60, 12000),
        ],
    );
    put_video_packs(&mut disc, PART_START + 12000, 10, true);
    let got = hddvd_content_scrambled(&mut disc, &udf, 0).expect("verdict");
    assert_eq!(got, Some(true));
}

#[test]
fn clear_packs_at_the_head_still_read_as_clear() {
    assert_eq!(head_only_verdict(100, false), Some(false));
    assert_eq!(head_only_verdict(10, false), Some(false));
}

#[test]
fn blank_evos_are_tried_only_up_to_the_clip_cap() {
    const DATA: u32 = 1_000_000;
    let specs: Vec<_> = (0..MAX_HDDVD_CLIPS as u32 + 300)
        .map(|i| {
            file(
                &format!("C{i:05}.EVO"),
                100_000 + i,
                DATA + i * 8,
                2048,
                true,
            )
        })
        .collect();
    let mut disc = MemDisc::new();
    lay_hddvd_clips(&mut disc, specs);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let mut src = FaultyDisc::new(disc, &[], bad_sector, 0);
    assert_eq!(hddvd_content_scrambled(&mut src, &udf, 0).unwrap(), None);
    let mut data: Vec<u32> = src.reads.clone();
    data.retain(|&lba| lba >= PART_START + DATA);
    data.sort_unstable();
    data.dedup();
    assert!(data.len() <= MAX_HDDVD_CLIPS, "{}", data.len());
}

// A ripped HD DVD that kept its (renamed) AACS folder: `evos` as (name, File Entry block, data
// block, sectors), no packs laid.
fn ripped_hd_dvd(evos: &[(&str, u32, u32, u32)]) -> MemDisc {
    let dir =
        |name: &str, icb_lba: u32, files| crate::udf::fixture::dir(name, icb_lba, files, vec![]);
    let evos = evos
        .iter()
        .map(|&(name, icb, data, sectors)| file(name, icb, data, u64::from(sectors) * 2048, true))
        .collect();
    let keys = file_with("MKBROM.AACS", 60, 4000, vec![1; 2048], true);
    let root = crate::udf::fixture::dir(
        "",
        10,
        vec![],
        vec![dir("HVDVD_TS", 20, evos), dir("ANY!", 30, vec![keys])],
    );
    volume(&root)
}

// The File Entry of the feature fails at the mount and reads later: its size is learnt only
// then, and it is sampled like the largest.
#[test]
fn a_feature_whose_size_came_late_is_sampled() {
    let scan = |scrambled: bool| {
        let mut disc = ripped_hd_dvd(&[
            ("FEATURE_1.EVO", 100, 5000, 300),
            ("TRAILER_1.EVO", 102, 8000, 100),
            ("TRAILER_2.EVO", 103, 9000, 100),
            ("TRAILER_3.EVO", 104, 10000, 100),
        ]);
        put_video_packs(&mut disc, PART_START + 5000, 300, scrambled);
        for lba in [8000, 9000, 10000] {
            put_video_packs(&mut disc, PART_START + lba, 100, false);
        }
        let mut src =
            FaultyDisc::new(disc, &[PART_START + 100], bad_sector, 0).after(AfterFault::Clears);
        Disc::scan_image(&mut src, 500_000, &crate::disc::ScanOptions::default()).expect("scan")
    };
    assert!(scan(true).encrypted);
    assert!(!scan(false).encrypted);
}

// A 100-sector trailer ahead of a 3000-sector feature that ends the partition, after `damage`.
fn trailer_and_feature(scrambled: bool, damage: fn(&mut MemDisc)) -> Disc {
    let mut disc = ripped_hd_dvd(&[
        ("TRAILER.EVO", 102, 4900, 100),
        ("FEATURE_1.EVO", 100, 5000, 3000),
    ]);
    put_video_packs(&mut disc, PART_START + 4900, 100, false);
    put_video_packs(&mut disc, PART_START + 5000, 3000, scrambled);
    damage(&mut disc);
    let opts = crate::disc::ScanOptions::default();
    Disc::scan_image(&mut disc, PART_START + 8100, &opts).expect("scan")
}

// The feature's File Entry states its size but its extent list cannot be followed: its packs
// are found in the sectors no EVO owns.
#[test]
fn a_feature_that_cannot_be_located_is_judged_by_the_disc() {
    let damage = |disc: &mut MemDisc| {
        let mut icb = [0u8; 2048];
        disc.read_sectors(PART_START + 100, 1, &mut icb, false)
            .expect("File Entry");
        icb[212..216].copy_from_slice(&0xFFFFu32.to_le_bytes());
        disc.put_bytes(PART_START + 100, &icb);
    };
    assert!(trailer_and_feature(true, damage).encrypted);
    assert!(!trailer_and_feature(false, damage).encrypted);
}

// The feature's name is lost from the folder list, so no EVO listed is it.
#[test]
fn a_cut_evo_list_is_searched_for_scrambled_packs() {
    let damage = |disc: &mut MemDisc| {
        let mut list = [0u8; 2048];
        disc.read_sectors(PART_START + 21, 1, &mut list, false)
            .expect("folder list");
        let name = b"FEATURE_1.EVO";
        let at = list
            .windows(name.len())
            .position(|w| w == name)
            .expect("the feature's entry");
        list[at..at + name.len()].fill(1);
        disc.put_bytes(PART_START + 21, &list);
    };
    assert!(trailer_and_feature(true, damage).encrypted);
    assert!(!trailer_and_feature(false, damage).encrypted);
}

// A root list that lost a folder's name may have lost the key folder: the packs decide.
#[test]
fn a_cut_root_list_does_not_pass_a_scrambled_hd_dvd_as_clear() {
    let scan = |scrambled: bool| {
        let dir = |name: &str, icb_lba: u32, files| {
            crate::udf::fixture::dir(name, icb_lba, files, vec![])
        };
        let evo = file("FEATURE_1.EVO", 100, 5000, 300 * 2048, true);
        let keys = file_with("MKBROM.AACS", 101, 6000, vec![1; 2048], true);
        let root = crate::udf::fixture::dir(
            "",
            10,
            vec![],
            vec![dir("HVDVD_TS", 20, vec![evo]), dir("\u{1}", 30, vec![keys])],
        );
        let mut disc = volume(&root);
        put_video_packs(&mut disc, PART_START + 5000, 300, scrambled);
        let opts = crate::disc::ScanOptions::default();
        Disc::scan_image(&mut disc, 500_000, &opts).expect("scan")
    };
    assert!(scan(true).encrypted);
    assert!(!scan(false).encrypted);
}

// Blank windows of a damaged feature do not end the search for its packs.
#[test]
fn a_blank_head_does_not_end_the_search_of_a_damaged_feature() {
    let mut disc = MemDisc::new();
    let udf = make_hddvd_fs(
        &mut disc,
        &[("FEATURE_1.EVO", 3000, 5000), ("TRAILER.EVO", 60, 12000)],
    );
    put_video_packs(&mut disc, PART_START + 5600, 32, true);
    put_video_packs(&mut disc, PART_START + 12000, 60, false);
    let bad = [PART_START + 6000, PART_START + 7000];
    let mut src = FaultyDisc::new(disc, &bad, bad_sector, 0);
    let got = hddvd_content_scrambled(&mut src, &udf, 0).unwrap();
    assert_eq!(got, Some(true));
}

// A feature whose File Entry records a hole cannot be located: the extents beside the hole are
// not counted as another clip's.
#[test]
fn a_feature_with_a_hole_is_judged_by_its_own_packs() {
    let damage = |disc: &mut MemDisc| {
        let mut icb = [0u8; 2048];
        disc.read_sectors(PART_START + 100, 1, &mut icb, false)
            .expect("File Entry");
        icb[212..216].copy_from_slice(&32u32.to_le_bytes());
        icb[216..248].fill(0);
        icb[216..220].copy_from_slice(&(2000u32 * 2048).to_le_bytes());
        icb[220..224].copy_from_slice(&5000u32.to_le_bytes());
        icb[232..236].copy_from_slice(&((1u32 << 30) | (1000 * 2048)).to_le_bytes());
        icb[236..240].copy_from_slice(&7000u32.to_le_bytes());
        disc.put_bytes(PART_START + 100, &icb);
        // The unrecorded extent holds nothing.
        disc.put_bytes(PART_START + 7000, &vec![0; 1000 * 2048]);
    };
    assert!(trailer_and_feature(true, damage).encrypted);
    assert!(!trailer_and_feature(false, damage).encrypted);
}
