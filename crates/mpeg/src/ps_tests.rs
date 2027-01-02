use super::*;
use titles::test_util::extent;

// --- PES header + PTS parsing ---

#[test]
fn pes_header_with_pts() {
    let mut demuxer = PsDemuxer::new();

    // PTS 90000 (1 s) behind prefix 2: bytes 0x21,0x00,0x05,0xBF,0x21.
    let pts_bytes = ts5(2, 90000);

    let mut data = vec![
        0x00, 0x00, 0x01, 0xE0, // video stream
        0x00, 0x0D, // length = 13
        0x80, 0x80, 0x05, // flags: PTS only, header_data_len=5
    ];
    data.extend_from_slice(&pts_bytes);
    data.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00]); // payload

    // Add a delimiter
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0xB9]); // program end

    let packets = demuxer.feed(&data);
    assert_eq!(packets.len(), 1);
    assert_eq!(packets[0].stream_id, 0xE0);
    assert_eq!(packets[0].pts, Some(90000));
    assert!(packets[0].dts.is_none());
    assert_eq!(packets[0].data, vec![0xDE, 0xAD, 0xBE, 0xEF, 0x00]);
}

#[test]
fn pes_header_with_pts_and_dts() {
    let mut demuxer = PsDemuxer::new();

    let pts_bytes = ts5(3, 180000); // PTS marker = 0x30
    let dts_bytes = ts5(1, 90000); // DTS marker = 0x10

    let mut data = vec![
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x11, // length = 17
        0x80, 0xC0, 0x0A, // flags: PTS+DTS, header_data_len=10
    ];
    data.extend_from_slice(&pts_bytes);
    data.extend_from_slice(&dts_bytes);
    data.extend_from_slice(&[0xCA, 0xFE]); // payload

    data.extend_from_slice(&[0x00, 0x00, 0x01, 0xB9]);

    let packets = demuxer.feed(&data);
    assert_eq!(packets.len(), 1);
    assert_eq!(packets[0].pts, Some(180000));
    assert_eq!(packets[0].dts, Some(90000));
}

// --- Private stream 1 sub-stream extraction ---

// The sub-header skipped follows the sub-stream id: 4 bytes for AC-3, DTS, DD+ and LPCM (whose
// 3-byte audio header stays for the LPCM parser), the id alone otherwise, clamped to the PES.
#[test]
fn private_stream_1_substreams_strip_their_sub_header() {
    let rows: [(&str, &[u8], &[u8]); 8] = [
        (
            "AC-3",
            &[0x80, 1, 0, 2, 0xAA, 0xBB, 0xCC, 0xDD],
            &[0xAA, 0xBB, 0xCC, 0xDD],
        ),
        ("DTS", &[0x88, 1, 0, 0, 0x11, 0x22], &[0x11, 0x22]),
        ("subtitle", &[0x20, 0xFF, 0xFE], &[0xFF, 0xFE]),
        ("LPCM", &[0xA0, 1, 0, 0, 0, 0, 0, 1, 2], &[0, 0, 0, 1, 2]),
        ("unknown id", &[0x70, 0x55, 0x66], &[0x55, 0x66]),
        ("shorter than its skip", &[0x80, 1], &[]),
        (
            "DD+",
            &[0xC0, 1, 0, 0, 0x0B, 0x77, 0xDE, 0xAD],
            &[0x0B, 0x77, 0xDE, 0xAD],
        ),
        ("DD+ 0xCA", &[0xCA, 1, 0, 1, 0x0B, 0x77], &[0x0B, 0x77]),
    ];
    for (row, body, es) in rows {
        let data = [&pes(0xBD, body)[..], &PROGRAM_END].concat();
        let packets = PsDemuxer::new().feed(&data);
        assert_eq!(packets.len(), 1, "{row}");
        assert_eq!(packets[0].stream_id, 0xBD, "{row}");
        assert_eq!(packets[0].sub_stream_id, Some(body[0]), "{row}");
        assert_eq!(packets[0].data, es, "{row}");
    }
}

#[test]
fn flush_emits_trailing_unbounded_video_pes() {
    let mut demuxer = PsDemuxer::new();
    // Unbounded (length 0) video PES with no trailing start code — the
    // common EOF case. feed() must not emit it (awaiting a delimiter),
    // but flush() must emit the tail rather than discarding it.
    let data = vec![
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, // video, length 0 (unbounded)
        0x80, 0x00, 0x00, // no PTS, header_data_len = 0
        0xAA, 0xBB, 0xCC, 0xDD,
    ];
    let fed = demuxer.feed(&data);
    assert!(fed.is_empty(), "unbounded PES not emitted until delimited");
    let flushed = demuxer.flush();
    assert_eq!(flushed.len(), 1, "flush emits the trailing PES");
    assert_eq!(flushed[0].stream_id, 0xE0);
    assert_eq!(flushed[0].data, vec![0xAA, 0xBB, 0xCC, 0xDD]);
}

// --- unbounded (length-0) video PES framing ---

#[test]
fn unbounded_video_pes_not_cut_by_embedded_start_codes() {
    // A length-0 video PES whose ES payload has embedded MPEG start codes (picture,
    // slice, GOP, sequence) must be delimited by the NEXT PS-layer boundary (here a
    // program-end 0xB9), not by the first embedded 00 00 01 inside the payload.
    let mut demuxer = PsDemuxer::new();

    let mut data = vec![
        0x00, 0x00, 0x01, 0xE0, // video stream
        0x00, 0x00, // length = 0 (unbounded)
        0x80, 0x00, 0x00, // flags: no PTS, header_data_len = 0
    ];
    // ES payload with embedded MPEG-2 start codes.
    let payload = [
        0x00, 0x00, 0x01, 0xB3, // sequence header
        0x11, 0x22, 0x00, 0x00, 0x01, 0x00, // picture start code
        0x33, 0x44, 0x00, 0x00, 0x01, 0x01, // slice
        0x55, 0x66,
    ];
    data.extend_from_slice(&payload);
    // PS-layer boundary that closes the unbounded PES.
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0xB9]);

    let packets = demuxer.feed(&data);
    assert_eq!(packets.len(), 1, "one PES, not several payload fragments");
    assert_eq!(packets[0].stream_id, 0xE0);
    // The whole ES payload survives — none of it discarded as bogus units.
    assert_eq!(packets[0].data, payload.to_vec());
}

#[test]
fn input_with_no_start_code_at_all_is_bounded() {
    // An extent with no 00 00 01 start code — zero-filled VOB, or AACS ciphertext
    // probed raw (see the HD-DVD probe) — must not accumulate. The whole-title feed
    // of a mux would otherwise grow the buffer to title size (~90 GB UHD).
    let mut demuxer = PsDemuxer::new();
    let chunk = vec![0u8; 1024 * 1024];
    for _ in 0..(MAX_PS_BUFFER / chunk.len() + 8) {
        assert!(demuxer.feed(&chunk).is_empty(), "no start code → no PES");
    }
    assert!(
        demuxer.buffer.len() <= MAX_PS_BUFFER,
        "buffer grew to {} with no start code ever seen (cap {})",
        demuxer.buffer.len(),
        MAX_PS_BUFFER
    );
    // Nothing in a start-code-free buffer can ever begin a unit except a
    // 2-byte 00 00 prefix, so the retained tail is tiny.
    assert!(
        demuxer.buffer.len() <= 2,
        "start-code-free tail retained {} bytes",
        demuxer.buffer.len()
    );
}

#[test]
fn unbounded_video_pes_over_cap_is_force_flushed() {
    // A corrupt unbounded PES followed by endless non-boundary bytes must not grow
    // the buffer without limit. This feeds a real start code first, exercising only
    // the in-PES cap; no-start-code path → `input_with_no_start_code_at_all_is_bounded`.
    let mut demuxer = PsDemuxer::new();
    let header = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    let packets = demuxer.feed(&header);
    assert!(packets.is_empty());
    // Feed >MAX_PS_BUFFER of bytes containing no PS-layer boundary.
    let chunk = vec![0x55u8; 1024 * 1024];
    let mut emitted = 0;
    for _ in 0..(MAX_PS_BUFFER / chunk.len() + 4) {
        emitted += demuxer.feed(&chunk).len();
    }
    assert!(
        demuxer.buffer.len() <= MAX_PS_BUFFER + chunk.len(),
        "buffer grew to {} (cap {})",
        demuxer.buffer.len(),
        MAX_PS_BUFFER
    );
    // The force-flush emits the over-long PES rather than accumulating it.
    assert!(emitted >= 1, "over-cap unbounded PES is force-flushed");
}

// --- DVD PID mapping ---

fn mk(stream_id: u8, sub: Option<u8>) -> PsPacket {
    PsPacket {
        stream_id,
        sub_stream_id: sub,
        pts: None,
        dts: None,
        data: vec![0xAA],
        source: None,
    }
}

// A video packet at feed byte `at` with presentation time `pts` (90 kHz).
fn video(at: u64, pts: u64) -> PsPacket {
    let mut p = mk(0xE0, None);
    p.pts = Some(pts);
    p.source = Some(packetizer::SourcePos::at_byte(at));
    p
}

// The PCI and DSI packets of a navigation pack at `at`, for a VOBU of `cell` timed
// `start..end`.
fn nav_pack(at: u64, cell: (u16, u8), start: u32, end: u32) -> [PsPacket; 2] {
    let mut pci = mk(PRIVATE_STREAM_2, None);
    pci.data = vec![0u8; 21];
    pci.data[13..17].copy_from_slice(&start.to_be_bytes());
    pci.data[17..21].copy_from_slice(&end.to_be_bytes());
    let mut dsi = mk(PRIVATE_STREAM_2, None);
    dsi.data = vec![0u8; 29];
    dsi.data[0] = 0x01;
    dsi.data[25..27].copy_from_slice(&cell.0.to_be_bytes());
    dsi.data[28] = cell.1;
    for p in [&mut pci, &mut dsi] {
        p.source = Some(packetizer::SourcePos::at_byte(at));
    }
    [pci, dsi]
}

// Feed `packets` through `nav`, returning the PTS of each kept non-navigation packet.
fn kept(nav: &mut VobuNav, packets: Vec<PsPacket>) -> Vec<u64> {
    let mut out = Vec::new();
    for mut p in packets {
        if nav.admit(&mut p) && !p.is_nav() {
            out.extend(p.pts);
        }
    }
    out
}

const SECTOR: u64 = 2048;

#[test]
fn vobu_nav_keeps_only_the_cell_each_extent_opens_with() {
    let extents = [extent(0, 10), extent(50, 10)];
    let mut nav = VobuNav::new(&extents);
    let s = |n: u64| n * SECTOR;
    let mut packets = Vec::new();
    // Extent 1 is cell (7, 2), with a unit of (8, 1) woven in.
    packets.extend(nav_pack(s(0), (7, 2), 0, 900));
    packets.push(video(s(1), 100));
    packets.extend(nav_pack(s(3), (8, 1), 50_000, 50_900));
    packets.push(video(s(4), 50_100));
    packets.extend(nav_pack(s(6), (7, 2), 900, 1_800));
    packets.push(video(s(7), 1_000));
    // Extent 2 opens with (8, 1): that is now the cell being read.
    packets.extend(nav_pack(s(10), (8, 1), 1_800, 2_700));
    packets.push(video(s(11), 1_900));
    packets.extend(nav_pack(s(12), (7, 2), 2_700, 3_600));
    packets.push(video(s(13), 2_800));
    assert_eq!(kept(&mut nav, packets), vec![100, 1_000, 1_900]);
    assert_eq!(nav.dropped_vobus, 2);
    assert_eq!(nav.joins, 0);
    // A packet the demuxer could not place passes untouched.
    let mut loose = mk(0xE0, None);
    assert!(nav.admit(&mut loose));
}

#[test]
fn vobu_nav_joins_each_vob_clock_onto_the_last() {
    // One cell per extent, as a title is read: VOB 4's cell, then VOB 5's.
    let cells = [extent(0, 2), extent(2, 10)];
    let mut nav = VobuNav::new(&cells);
    let s = |n: u64| n * SECTOR;
    let mut packets = Vec::new();
    // VOB 4 runs 0.1 s .. 126.6 s; VOB 5 restarts its clock at 0.07 s.
    packets.extend(nav_pack(s(0), (4, 1), 9_000, 11_394_000));
    packets.push(video(s(1), 11_390_000));
    packets.extend(nav_pack(s(2), (5, 1), 6_300, 60_300));
    packets.push(video(s(3), 6_300));
    packets.push(video(s(4), 1_000)); // audio that leads its video in the new VOB
    packets.extend(nav_pack(s(5), (5, 1), 60_300, 114_300));
    packets.push(video(s(6), 60_300));
    let shift = 11_394_000 - 6_300;
    assert_eq!(
        kept(&mut nav, packets),
        vec![11_390_000, 6_300 + shift, 1_000 + shift, 60_300 + shift]
    );
    assert_eq!(nav.joins, 1);
}

#[test]
fn parse_extended_stream_id_skips_pts_and_dts_before_the_extension() {
    // A 0xFD VC-1 PES opening an AU carries PTS (often DTS), which the parser must skip to
    // reach PES_extension: ext_flags 0x01, field_len 0x81, then stream_id_extension 0x55.
    for (row, flags2, skip) in [("bare", 0x01, 0), ("PTS", 0x81, 5), ("PTS+DTS", 0xC1, 10)] {
        let mut pkt = vec![0x00, 0x00, 0x01, EXTENDED_STREAM_ID];
        let mut opt = vec![0xFFu8; skip];
        opt.extend_from_slice(&[0x01, 0x81, 0x55]);
        let es = [0xDEu8, 0xAD];
        let len = (3 + opt.len() + es.len()) as u16;
        pkt.extend_from_slice(&len.to_be_bytes());
        pkt.extend_from_slice(&[0x80, flags2, opt.len() as u8]);
        pkt.extend_from_slice(&opt);
        pkt.extend_from_slice(&es);

        let parsed = parse_pes_packet(&pkt).expect(row);
        assert_eq!(parsed.stream_id, EXTENDED_STREAM_ID, "{row}");
        assert_eq!(parsed.sub_stream_id, Some(0x55), "{row}");
        assert_eq!(parsed.data, es, "{row}: the payload is ES verbatim");
        assert_eq!(parsed.dvd_pid(), Some(hddvd_extended_pid(0x55)), "{row}");
        assert_eq!(parsed.dvd_pid(), Some(0xFD55), "{row}");
    }
}

#[test]
fn parse_extended_stream_id_without_extension_yields_no_sub_id() {
    // A 0xFD PES that declares no PES_extension (flags2=0x00) can't carry a
    // stream_id_extension → sub_stream_id None, and dvd_pid falls through.
    let mut pkt = vec![0x00, 0x00, 0x01, EXTENDED_STREAM_ID];
    let es = [0x11u8, 0x22];
    let len = (3 + es.len()) as u16;
    pkt.extend_from_slice(&len.to_be_bytes());
    pkt.extend_from_slice(&[0x80, 0x00, 0x00]);
    pkt.extend_from_slice(&es);

    let parsed = parse_pes_packet(&pkt).expect("parses");
    assert_eq!(parsed.sub_stream_id, None);
    assert_eq!(parsed.dvd_pid(), None);
    assert_eq!(parsed.data, es);
}

/// Inference (US5987417 "1100 0***b or 1101 0***b"): extension `0xD0|n` routes to PID
/// `0x00D0|n` and pairs with base `0xC0|n`.
#[test]
fn extension_packets_route_and_pair_by_stream_number() {
    for n in 0..8u8 {
        assert_eq!(mk(0xD0 | n, None).dvd_pid(), Some(0x00D0 | u16::from(n)));
        assert_eq!(
            dvd_mpeg_audio_extension_base(0x00D0 | u16::from(n)),
            Some(0x00C0 | u16::from(n))
        );
    }
    assert_eq!(mk(0xD8, None).dvd_pid(), None);
    assert_eq!(mk(0xCF, None).dvd_pid(), None);
    assert_eq!(dvd_mpeg_audio_extension_base(0x00C1), None);
    assert_eq!(dvd_mpeg_audio_extension_base(0x00D8), None);
    assert_eq!(dvd_mpeg_audio_extension_base(0xBDD0), None);
}

#[test]
fn dvd_pid_matches_scanner_assignment() {
    // Video → 0xE0 (matches dvd.rs VideoStream pid).
    for sid in 0xE0u8..=0xEF {
        assert_eq!(
            mk(sid, None).dvd_pid(),
            Some(DVD_VIDEO_PID),
            "stream_id {sid:#04x}"
        );
    }
    // PID = 0xBD00 | sub_stream_id — unique per sub-id, no collision.
    assert_eq!(mk(0xBD, Some(0x80)).dvd_pid(), Some(0xBD80)); // AC-3 #0
    assert_eq!(mk(0xBD, Some(0x81)).dvd_pid(), Some(0xBD81)); // AC-3 #1
    assert_eq!(mk(0xBD, Some(0x88)).dvd_pid(), Some(0xBD88)); // DTS  #0
    assert_eq!(mk(0xBD, Some(0xA0)).dvd_pid(), Some(0xBDA0)); // LPCM #0
    // VobSub subtitle 0x20/0x21 → 0x20 / 0x21 (identity).
    assert_eq!(mk(0xBD, Some(0x20)).dvd_pid(), Some(0x20));
    assert_eq!(mk(0xBD, Some(0x21)).dvd_pid(), Some(0x21));
    // MPEG audio stream n (PES id 0xC0|n) → PID = its stream id, DVD's 8 streams only.
    assert_eq!(mk(0xC0, None).dvd_pid(), Some(0xC0));
    assert_eq!(mk(0xC7, None).dvd_pid(), Some(0xC7));
    assert_eq!(mk(0xC8, None).dvd_pid(), None);
    // Unmappable: private stream 2, bogus sub-id.
    assert_eq!(mk(0xBF, None).dvd_pid(), None);
    assert_eq!(mk(0xBD, Some(0x10)).dvd_pid(), None);
}

/// Program-end start code (00 00 01 B9) — used as a delimiter so a
/// bounded or unbounded PES preceding it is fully framed.
const PROGRAM_END: [u8; 4] = [0x00, 0x00, 0x01, 0xB9];

// ── pack header (0xBA) framing ────────────────────────────────────────

#[test]
fn pack_header_waits_for_full_14_bytes() {
    // A pack header needs 14 bytes (MPEG-2). A buffer with only the
    // start code + a few bytes must NOT advance past it — the demuxer
    // waits for more data rather than misframing.
    let mut demuxer = PsDemuxer::new();
    // 00 00 01 BA then only 6 of the 10 remaining pack bytes.
    let partial = vec![0x00, 0x00, 0x01, 0xBA, 0x44, 0x00, 0x04, 0x00, 0x04, 0x01];
    let p = demuxer.feed(&partial);
    assert!(p.is_empty());
    // Now supply the rest of the pack (stuffing=0) plus a PES + delimiter.
    let mut rest = vec![0x01, 0x89, 0xC3, 0xF8]; // mux_rate(3) + stuffing byte
    rest.extend(pes(0xE0, &[0xAB, 0xCD]));
    rest.extend_from_slice(&PROGRAM_END);
    let p2 = demuxer.feed(&rest);
    assert_eq!(p2.len(), 1, "PES after a now-complete pack header parses");
    assert_eq!(p2[0].data, vec![0xAB, 0xCD]);
}

#[test]
fn pack_header_stuffing_length_consumed() {
    // pack_stuffing_length = low 3 bits of byte 13 (ISO 13818-1 §2.5.3.4); skip
    // exactly 14 + stuffing bytes. The stuffing holds a DECOY PES start code
    // (00 00 01 E0…): under-consuming it re-syncs onto the decoy and emits a bogus PES.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![
        0x00, 0x00, 0x01, 0xBA, 0x44, 0x00, 0x04, 0x00, 0x04, 0x01, 0x01, 0x89, 0xC3,
        0xFD, // stuffing_length = 5 (low 3 bits of 0xFD = 0b101)
        // 5 stuffing bytes containing a decoy PES start code.
        0x00, 0x00, 0x01, 0xE0, 0xDE,
    ];
    // Real PES carries 0x11 0x22; the decoy (if mis-parsed) would carry
    // garbage with a different/short payload.
    data.extend(pes(0xE0, &[0x11, 0x22]));
    data.extend_from_slice(&PROGRAM_END);
    let p = demuxer.feed(&data);
    assert_eq!(p.len(), 1, "exactly the real PES; the decoy was skipped");
    assert_eq!(p[0].data, vec![0x11, 0x22]);
}

// ── PES length / boundary handling ────────────────────────────────────

#[test]
fn bounded_pes_waits_for_full_declared_length() {
    // A PES with a non-zero PES_packet_length must not be emitted until
    // all 6 + length bytes are buffered — never emit a short frame.
    let mut demuxer = PsDemuxer::new();
    // length = 5 → total 11 bytes, supply only 9.
    let head = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x05, 0x80, 0x00, 0x00];
    assert!(demuxer.feed(&head).is_empty());
    // supply the remaining 2 payload bytes.
    let p = demuxer.feed(&[0xEE, 0xFF]);
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].data, vec![0xEE, 0xFF]);
}

#[test]
fn padding_stream_0xbe_is_dropped() {
    // Padding stream (0xBE) carries no ES (ISO 13818-1 Table 2-22) and
    // must produce no PsPacket — only the real PES survives.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![0x00, 0x00, 0x01, 0xBE, 0x00, 0x04, 0xFF, 0xFF, 0xFF, 0xFF];
    data.extend(pes(0xE0, &[0x01, 0x02]));
    data.extend_from_slice(&PROGRAM_END);
    let p = demuxer.feed(&data);
    assert_eq!(p.len(), 1, "padding stream dropped; only real PES emitted");
    assert_eq!(p[0].stream_id, 0xE0);
}

#[test]
fn private_stream_2_0xbf_has_no_pes_extension() {
    // private_stream_2 (0xBF) carries no standard PES header extension
    // (ISO 13818-1 Table 2-22): the bytes after the 6-byte prefix are
    // raw payload, NOT flags/header_data_length. No PTS, no sub-stream.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![0x00, 0x00, 0x01, 0xBF, 0x00, 0x04, 0xDE, 0xAD, 0xBE, 0xEF];
    data.extend_from_slice(&PROGRAM_END);
    let p = demuxer.feed(&data);
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].stream_id, 0xBF);
    assert_eq!(p[0].pts, None, "0xBF carries no PTS");
    assert_eq!(p[0].sub_stream_id, None);
    assert_eq!(p[0].data, vec![0xDE, 0xAD, 0xBE, 0xEF]);
}

// `is_nav()` separates the one expected-unmappable DVD stream (private_stream_2 nav packs)
// from any other `dvd_pid() == None`, which is an unexpected lost stream.
#[test]
fn only_private_stream_2_is_navigation_and_never_a_routable_stream() {
    // Demux a program stream carrying, in order: a navigation pack, MPEG-2
    // video, an AC-3 audio substream, and an MPEG audio stream (a track, NOT
    // navigation).
    let mut demuxer = PsDemuxer::new();
    let mut data = Vec::new();
    // private_stream_2: no PES extension, payload follows the 6-byte prefix.
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0xBF, 0x00, 0x02, 0x00, 0x01]);
    // video 0xE0
    data.extend(pes(0xE0, &[0x11, 0x22]));
    // private_stream_1 with AC-3 sub-stream 0x80 (4 bytes of substream header
    // follow the sub-id on DVD).
    data.extend(pes(0xBD, &[0x80, 0x01, 0x00, 0x03, 0x00, 0xAA, 0xBB]));
    // MPEG audio 0xC0
    data.extend(pes(0xC0, &[0x33, 0x44]));
    data.extend_from_slice(&PROGRAM_END);

    let packets = demuxer.feed(&data);
    assert_eq!(packets.len(), 4, "four PES packets demuxed");

    let nav: Vec<u8> = packets
        .iter()
        .filter(|p| p.is_nav())
        .map(|p| p.stream_id)
        .collect();
    assert_eq!(
        nav,
        vec![0xBF],
        "exactly the private_stream_2 pack is navigation"
    );

    for p in &packets {
        if p.is_nav() {
            assert_eq!(
                p.dvd_pid(),
                None,
                "a navigation pack must not also route to a track"
            );
        }
    }
    // The MPEG-audio packet is a real track: it routes, and is never navigation.
    let mpa = packets.iter().find(|p| p.stream_id == 0xC0).unwrap();
    assert_eq!(mpa.dvd_pid(), Some(0xC0), "MPEG audio routes by its PES id");
    assert!(!mpa.is_nav());
}

#[test]
fn unknown_start_code_is_skipped_not_parsed() {
    // A start code with an ID outside the known PS-layer set
    // (e.g. 0xB0, reserved) must be skipped 4 bytes and not derail
    // the following real PES.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![0x00, 0x00, 0x01, 0xB0]; // unknown/reserved code
    data.extend(pes(0xE0, &[0x9A, 0xBC]));
    data.extend_from_slice(&PROGRAM_END);
    let p = demuxer.feed(&data);
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].data, vec![0x9A, 0xBC]);
}

// ── dvd_audio_pid / dvd_subtitle_pid range boundaries ─────────────────

#[test]
fn hddvd_ddplus_substream_maps_to_bd_pid() {
    // HD-DVD Dolby Digital Plus sub-ids 0xC0..=0xC7 map to 0xBD00|sub,
    // distinct per track and disjoint from the DVD audio space. A DVD never
    // emits these, so the range is purely additive.
    assert_eq!(dvd_audio_pid(0xC0), Some(0xBDC0));
    assert_eq!(dvd_audio_pid(0xC3), Some(0xBDC3));
    assert_eq!(dvd_audio_pid(0xC7), Some(0xBDC7));
    // Just outside the range.
    assert_eq!(dvd_audio_pid(0xBF), None);
    // G17: the whole E-AC-3 sub-id range 0xC0..=0xCF (mpg:// allocates 0xC8..).
    assert_eq!(dvd_audio_pid(0xC8), Some(0xBDC8));
    assert_eq!(dvd_audio_pid(0xCF), Some(0xBDCF));
    assert_eq!(dvd_audio_pid(0xD0), None);
    assert_eq!(mk(0xBD, Some(0xCA)).dvd_pid(), Some(0xBDCA));
    assert_eq!(mk(0xBD, Some(0xCA)).dvd_pid(), Some(0xBDCA));
}

// ── flushing semantics ────────────────────────────────────────────────

#[test]
fn flush_discards_incomplete_bounded_pes() {
    // A bounded PES short of its declared length is genuinely incomplete
    // and must be DROPPED at flush — not emitted with a truncated payload.
    let mut demuxer = PsDemuxer::new();
    // length=10 but only 2 payload bytes supplied.
    let head = vec![
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x0A, 0x80, 0x00, 0x00, 0xAA, 0xBB,
    ];
    assert!(demuxer.feed(&head).is_empty());
    let flushed = demuxer.flush();
    assert!(
        flushed.is_empty(),
        "incomplete bounded PES must not be emitted on flush"
    );
}

#[test]
fn pes_header_data_length_skips_pts_when_flag_unset() {
    // If pts_dts_flags == 0 the 5 "PTS" bytes after the fixed header are
    // ES, not a timestamp. A PES with header_data_length=0 and no PTS
    // flag must surface no PTS and keep all payload bytes.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x06, 0x80, 0x00, 0x00, 0x21, 0x00, 0x01,
    ];
    // 0x21 0x00 0x01 look like the start of a PTS field but must NOT be
    // parsed as one (flags2 = 0x00 ⇒ no PTS).
    data.extend_from_slice(&PROGRAM_END);
    let p = demuxer.feed(&data);
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].pts, None);
    assert_eq!(p[0].data, vec![0x21, 0x00, 0x01]);
}

#[test]
fn unbounded_video_pes_framed_by_next_pes_not_embedded_audio_code() {
    // An unbounded (length 0) video PES must be delimited by the next PS-layer unit.
    // A following AUDIO PES (0xC0) is a valid boundary, so the video ES keeps its
    // embedded 00 00 01 00 picture code but stops at the audio PES start.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    let video_payload = [0x11, 0x00, 0x00, 0x01, 0x00, 0x22]; // embedded picture SC
    data.extend_from_slice(&video_payload);
    // Next PS-layer unit: an audio PES (bounded).
    data.extend(pes(0xC0, &[0x99, 0x88]));
    data.extend_from_slice(&PROGRAM_END);
    let p = demuxer.feed(&data);
    assert_eq!(p.len(), 2, "video PES + audio PES");
    assert_eq!(p[0].stream_id, 0xE0);
    assert_eq!(
        p[0].data, video_payload,
        "video ES keeps its embedded start code, stops at the audio PES"
    );
    assert_eq!(p[1].stream_id, 0xC0);
    assert_eq!(p[1].data, vec![0x99, 0x88]);
}

// The other tests read the cap through its own name: pin the value.
#[test]
fn max_ps_buffer_has_the_documented_value() {
    assert_eq!(MAX_PS_BUFFER, 4 * 1024 * 1024);
}

// Pack-header framing must accept an EXACT fit, not wait for data that will never come;
// preceded by an unrelated start code so `sc != 0`.
#[test]
fn pack_header_exact_fit_is_consumed_not_awaited() {
    // Case 1: mandatory 14 bytes, no stuffing, nothing else buffered.
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![0x00, 0x00, 0x01, 0xB0]; // unknown SC -> sc == 4 below
    data.extend_from_slice(&[
        0x00, 0x00, 0x01, 0xBA, 0x44, 0x00, 0x04, 0x00, 0x04, 0x01, 0x01, 0x89, 0xC3,
        0xF8, // stuffing_length = 0
    ]);
    assert!(demuxer.feed(&data).is_empty(), "a pack yields no PES");
    assert!(
        demuxer.buffer.is_empty(),
        "an exact-fit pack (no stuffing) must be fully consumed, not held \
             waiting for bytes that will never arrive"
    );

    // Case 2: 3 stuffing bytes, behind a pack that does not start the buffer.
    let mut demuxer2 = PsDemuxer::new();
    let mut data2 = vec![0x00, 0x00, 0x01, 0xB0];
    data2.extend_from_slice(&[
        0x00, 0x00, 0x01, 0xBA, 0x44, 0x00, 0x04, 0x00, 0x04, 0x01, 0x01, 0x89, 0xC3,
        0xFB, // stuffing_length = 3
        0xFF, 0xFF, 0xFF,
    ]);
    assert!(demuxer2.feed(&data2).is_empty());
    assert!(
        demuxer2.buffer.is_empty(),
        "an exact-fit pack WITH stuffing must be fully consumed"
    );
}

// System-header framing needs exactly `6 + header_length` bytes; at `header_length == 0`
// both boundary checks coincide at `len == 6`.
#[test]
fn system_header_zero_length_exact_fit_is_consumed_not_awaited() {
    let mut demuxer = PsDemuxer::new();
    let data = vec![0x00, 0x00, 0x01, 0xBB, 0x00, 0x00]; // header_length = 0
    assert!(demuxer.feed(&data).is_empty());
    assert!(
        demuxer.buffer.is_empty(),
        "a zero-length system header, fully present, must not be held awaiting more data"
    );
}

// `header_len` is 16-bit big-endian: 300 is 0x012C. A decoy start code sits where a length
// read as its low byte (44) would resume.
#[test]
fn system_header_length_high_byte_is_not_dropped() {
    let mut demuxer = PsDemuxer::new();
    let mut data = vec![0x00, 0x00, 0x01, 0xBB, 0x01, 0x2C]; // header_length = 300
    let mut body = vec![0xCCu8; 300];
    // Decoy PES start code at body offset 44 -> absolute offset 50,
    // exactly where a misread length of 44 (0x2C) would resume scanning
    // (6 + 44 == 50).
    let decoy = [
        0x00, 0x00, 0x01, 0xC0, 0x00, 0x05, 0x80, 0x00, 0x00, 0x99, 0x99,
    ];
    body[44..44 + decoy.len()].copy_from_slice(&decoy);
    data.extend_from_slice(&body);
    // The real PES follows the full (306-byte) system header.
    data.extend(pes(0xC0, &[0x77, 0x88]));
    data.extend_from_slice(&PROGRAM_END);

    let packets = demuxer.feed(&data);
    assert_eq!(
        packets.len(),
        1,
        "the decoy start code embedded in the system header body must stay \
             buried in the skipped body, not surface as a second PES"
    );
    assert_eq!(packets[0].data, vec![0x77, 0x88]);
}

// `sc + 3 >= data.len()` must stay an ADDITION: `+`->`-` at `sc == 0` underflows and panics
// on a bare trailing start code.
#[test]
fn find_ps_boundary_handles_a_bare_start_code_at_the_buffer_head() {
    assert_eq!(
        find_ps_boundary(&[0x00, 0x00, 0x01], 0),
        (None, 0),
        "an undecided trailing start code is not proved boundary-free"
    );
}

// An unbounded PES's boundary search must not restart at the PES header on every feed
// (quadratic work). `boundary_bytes_scanned` measures the work bound directly.
#[test]
fn an_unterminated_pes_is_not_rescanned_from_its_header_every_feed() {
    const CHUNKS: usize = 256;
    const CHUNK: usize = 4096;

    let mut demuxer = PsDemuxer::new();
    // Unbounded PES header (length 0), then payload that carries no start
    // code at all, so no PS-layer boundary is ever found.
    demuxer.feed(&[0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00]);
    for _ in 0..CHUNKS {
        assert!(
            demuxer.feed(&[0xFFu8; CHUNK]).is_empty(),
            "no boundary yet, so no PES can be emitted"
        );
    }

    let fed = (CHUNKS * CHUNK) as u64;
    assert!(
        demuxer.boundary_bytes_scanned <= 2 * fed,
        "boundary search examined {} bytes over {fed} bytes of payload — \
             the scan must advance with the buffer, not restart at the PES header",
        demuxer.boundary_bytes_scanned
    );

    // ...and the cursor must not have cost correctness: the PES still ends
    // at the pack header that finally arrives, with its whole payload.
    let packets = demuxer.feed(&SWALLOW_PACK);
    assert_eq!(packets.len(), 1, "the pack header terminates the PES");
    assert_eq!(
        packets[0].data.len(),
        CHUNKS * CHUNK,
        "the whole accumulated payload belongs to the PES"
    );
}

// The resume cursor is a buffer offset and must be rebased on drain — the only test where a
// drain happens while the cursor is live, so both halves of the rebase arithmetic get
// exercised.
#[test]
fn a_resume_cursor_survives_the_drain_of_units_ahead_of_the_unbounded_pes() {
    // Payload fed in the SAME chunk that opens the PES. Large enough that
    // re-scanning it is unmistakable in `boundary_bytes_scanned`.
    const PAYLOAD: usize = 64 * 1024;

    // A length-BOUNDED PES — a complete unit, so the loop consumes it and
    // `pos` advances past it before breaking on the unbounded PES.
    const BOUNDED_PES: [u8; 11] = [
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x05, 0x80, 0x00, 0x00, 0xAA, 0xBB,
    ];
    // The unbounded (length-0) video PES whose scan must be resumed.
    const OPEN_PES: [u8; 9] = [0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    // Bytes drained ahead of the unbounded PES on the first feed — the
    // `pos` the cursor must be rebased by.
    const DRAINED: usize = SWALLOW_PACK.len() + BOUNDED_PES.len();

    let mut demuxer = PsDemuxer::new();
    let mut first = SWALLOW_PACK.to_vec();
    first.extend_from_slice(&BOUNDED_PES);
    first.extend_from_slice(&OPEN_PES);
    first.extend_from_slice(&[0xFFu8; PAYLOAD]);
    let head = demuxer.feed(&first);
    assert_eq!(
        head.len(),
        1,
        "the bounded PES ahead of the open one is emitted immediately, \
             which is what makes the buffer drain with a cursor live"
    );

    // The terminating pack arrives at the head of the next feed, within `DRAINED` bytes of
    // where the previous scan stopped: what a cursor not rebased would skip.
    assert!(
        SWALLOW_PACK.len() <= DRAINED,
        "the terminating pack must fit inside the window a stale \
             `searched_to` would skip"
    );
    let packets = demuxer.feed(&SWALLOW_PACK);
    assert_eq!(
        packets.len(),
        1,
        "the pack header terminates the open PES; a scan resumed past it \
             never sees it and the PES runs on"
    );
    assert_eq!(
        packets[0].data.len(),
        PAYLOAD,
        "exactly the payload fed belongs to the PES"
    );

    // Work bound: the payload is proved boundary-free ONCE. Re-scanning it
    // after the drain roughly doubles this.
    assert!(
        demuxer.boundary_bytes_scanned <= (PAYLOAD + 1024) as u64,
        "boundary search examined {} bytes over {PAYLOAD} bytes of payload — \
             a cursor left un-rebased across the drain never matches the PES's \
             new offset, so the scan restarts at the header",
        demuxer.boundary_bytes_scanned
    );
}

#[test]
fn find_ps_boundary_recognises_a_lone_pack_header() {
    let data = [0x00, 0x00, 0x01, PACK_HEADER_ID, 0xAA];
    assert_eq!(
        find_ps_boundary(&data, 0),
        (Some(0), 0),
        "a pack header start code alone must register as a PS-layer boundary"
    );
}

// Arms EVERY optional PES-header/PES_extension field at once with a known byte count, so a
// single wrong skip anywhere in the walk to `stream_id_extension` lands on the
// wrong byte.
#[test]
fn parse_stream_id_extension_walks_every_optional_field_to_the_right_offset() {
    // flags2: PTS/DTS absent (00), ESCR/ES_rate/DSM_trick_mode/
    // additional_copy_info/PES_CRC all present, PES_extension present.
    let flags2 = 0x20 | 0x10 | 0x08 | 0x04 | 0x02 | 0x01; // 0x3F
    let mut opt = Vec::new();
    opt.extend_from_slice(&[0u8; 6]); // ESCR
    opt.extend_from_slice(&[0u8; 3]); // ES_rate
    opt.push(0); // DSM_trick_mode
    opt.push(0); // additional_copy_info
    opt.extend_from_slice(&[0u8; 2]); // PES_CRC
    // PES_extension: every optional sub-field present + extension_flag_2.
    let ext_flags = 0x80 | 0x40 | 0x20 | 0x10 | 0x01;
    opt.push(ext_flags);
    opt.extend_from_slice(&[0u8; 16]); // PES_private_data
    opt.push(2); // pack_header_field length
    opt.extend_from_slice(&[0u8; 2]); // pack_header_field data
    opt.extend_from_slice(&[0u8; 2]); // program_packet_sequence_counter
    opt.extend_from_slice(&[0u8; 2]); // P-STD_buffer
    opt.push(0x81); // PES_extension_field_length (marker + 7 bits, value unused)
    opt.push(0x55); // stream_id_extension (top bit clear)

    let mut pkt = vec![0x00, 0x00, 0x01, EXTENDED_STREAM_ID];
    let es = [0xDEu8, 0xAD];
    let len = (3 + opt.len() + es.len()) as u16;
    pkt.extend_from_slice(&len.to_be_bytes());
    pkt.extend_from_slice(&[0x80, flags2, opt.len() as u8]);
    pkt.extend_from_slice(&opt);
    pkt.extend_from_slice(&es);

    let parsed = parse_pes_packet(&pkt).expect("parses");
    assert_eq!(
        parsed.sub_stream_id,
        Some(0x55),
        "stream_id_extension reached correctly after walking every optional field"
    );
    assert_eq!(parsed.data, es);
}

// A length-bounded PES must be emitted the moment its declared length is EXACTLY satisfied,
// not held back — a `>` for `>=` would misclassify an exact fit as "not
// enough data".
#[test]
fn length_bounded_pes_exact_fit_is_emitted_not_awaited() {
    let mut demuxer = PsDemuxer::new();
    let payload = [0x11u8, 0x22, 0x33, 0x44, 0x55];
    let mut data = vec![0x00, 0x00, 0x01, 0xC0]; // audio stream id
    let pes_packet_len = (3 + payload.len()) as u16; // flags+header_len byte + payload
    data.extend_from_slice(&pes_packet_len.to_be_bytes());
    data.extend_from_slice(&[0x80, 0x00, 0x00]); // no PTS/DTS, header_data_len = 0
    data.extend_from_slice(&payload);
    assert_eq!(data.len(), 6 + pes_packet_len as usize, "sanity: exact fit");

    let packets = demuxer.feed(&data);
    assert_eq!(
        packets.len(),
        1,
        "an exact-fit length-bounded PES must be emitted immediately, \
             not held awaiting a byte that will never come"
    );
    assert_eq!(packets[0].data, payload);
    assert!(
        demuxer.buffer.is_empty(),
        "the exact-fit PES must be fully consumed, leaving nothing buffered"
    );
}

// ── MPEG-1 system streams (ISO/IEC 11172-1; mpg-output-design v5 §4 step 1, J6) ──

// An 11172-1 pack header: '0010', SCR (3+15+15 bits with markers), mux_rate.
fn mpeg1_pack(scr: u64) -> Vec<u8> {
    let mut p = vec![0, 0, 1, 0xBA];
    p.push(0x21 | (((scr >> 30) & 7) << 1) as u8);
    p.push((scr >> 22) as u8);
    p.push(0x01 | (((scr >> 15) & 0x7F) << 1) as u8);
    p.push((scr >> 7) as u8);
    p.push(0x01 | ((scr & 0x7F) << 1) as u8);
    p.extend_from_slice(&[0x80, 0x1B, 0x83]);
    p
}

// An 11172-1 packet: stuffing, the STD buffer field, then one timestamp form.
fn mpeg1_packet(id: u8, ts: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut body = vec![0xFF, 0xFF, 0x40 | 0x20, 0x2E];
    body.extend_from_slice(ts);
    body.extend_from_slice(payload);
    let mut p = vec![0, 0, 1, id];
    p.extend_from_slice(&(body.len() as u16).to_be_bytes());
    p.extend(body);
    p
}

fn ts5(prefix: u8, t: u64) -> Vec<u8> {
    let mut v = Vec::new();
    crate::mpg::pack::push_timestamp(&mut v, prefix, t);
    v
}

// Design §4 step 1: "'0010' → ISO/IEC 11172-1 §2.4.3.2 pack header … 12 bytes, no stuffing
// field"; the PES form "'0010' + PTS", "'0011' + PTS + '0001' + DTS", "'0000 1111'".
#[test]
fn mpeg1_packs_and_packets_parse() {
    let mut s = mpeg1_pack(90_000);
    s.extend(mpeg1_packet(0xC0, &ts5(0b0010, 3_600), &[0xFF, 0xFD, 1, 2]));
    s.extend(mpeg1_packet(
        0xE0,
        &[&ts5(0b0011, 7_200)[..], &ts5(0b0001, 3_600)[..]].concat(),
        &[0, 0, 1, 0xB3, 9],
    ));
    s.extend(mpeg1_packet(0xC0, &[0x0F], &[7, 8]));
    s.extend_from_slice(&[0, 0, 1, 0xB9]);
    let mut d = PsDemuxer::new();
    let got: Vec<PsPacket> = d.feed(&s).into_iter().chain(d.flush()).collect();
    assert_eq!(got.len(), 3, "{got:?}");
    assert_eq!(
        (got[0].stream_id, got[0].pts, got[0].data.clone()),
        (0xC0, Some(3_600), vec![0xFF, 0xFD, 1, 2])
    );
    assert_eq!((got[1].pts, got[1].dts), (Some(7_200), Some(3_600)));
    assert_eq!(got[1].data, vec![0, 0, 1, 0xB3, 9]);
    assert_eq!((got[2].pts, got[2].data.clone()), (None, vec![7, 8]));
}

// Design §4 step 1: the layout is chosen "per pack … from the marker bits"; anything else
// is a lost sync, resynced on the next start code.
#[test]
fn pack_forms_switch_per_pack_and_a_bad_marker_resyncs() {
    let mut s = mpeg1_pack(0);
    s.extend(mpeg1_packet(0xC0, &ts5(0b0010, 100), &[1]));
    // A garbage "pack" whose marker bits are neither '01' nor '0010'.
    s.extend_from_slice(&[0, 0, 1, 0xBA, 0xC0, 0, 0, 0]);
    // An MPEG-2 pack, then an MPEG-2 PES.
    s.extend_from_slice(&SWALLOW_PACK);
    let mut p2 = vec![0, 0, 1, 0xC0, 0, 9, 0x80, 0x80, 5];
    p2.extend_from_slice(&ts5(0b0010, 200));
    p2.push(2);
    s.extend(p2);
    let mut d = PsDemuxer::new();
    let got: Vec<PsPacket> = d.feed(&s).into_iter().chain(d.flush()).collect();
    let v: Vec<(Option<u64>, Vec<u8>)> = got.iter().map(|p| (p.pts, p.data.clone())).collect();
    assert_eq!(v, vec![(Some(100), vec![1]), (Some(200), vec![2])]);
}

// A synthetic program stream: odd-sized packs (not 2048-aligned) of bounded video, AC-3
// and subpicture PES, a PSM, garbage between units, unbounded video PES carrying embedded
// start codes, and a trailing unbounded PES only EOF ends.
fn mixed_program_stream() -> Vec<u8> {
    let pack = |extra: u8| -> Vec<u8> {
        let mut p = vec![
            0,
            0,
            1,
            0xBA,
            0x44,
            0,
            4,
            0,
            4,
            1,
            1,
            0x89,
            0xC3,
            0xF8 | extra,
        ];
        p.extend(std::iter::repeat_n(0xFF, extra as usize));
        p
    };
    let pes = |id: u8, sub: Option<u8>, pts: u64, body: &[u8], bounded: bool| -> Vec<u8> {
        let mut payload = Vec::new();
        payload.extend_from_slice(&ts5(2, pts));
        if let Some(s) = sub {
            payload.extend_from_slice(&[s, 1, 0, 1]);
        }
        payload.extend_from_slice(body);
        let len = if bounded { payload.len() + 3 } else { 0 };
        let mut v = vec![0, 0, 1, id, (len >> 8) as u8, len as u8, 0x80, 0x80, 5];
        v.extend(payload);
        v
    };
    let mut s = vec![0x47, 0x00, 0x01];
    s.extend([0, 0, 1, 0xBC, 0, 4, 0xE0, 0xFF, 0, 0]);
    for i in 0..60u64 {
        s.extend(pack((i % 4) as u8));
        let video: Vec<u8> = (0..(300 + i * 97) % 4000)
            .map(|b| (b * 13 + i) as u8 | 1)
            .collect();
        let bounded = i % 5 != 0;
        let mut body = video.clone();
        if !bounded {
            body.extend([0, 0, 1, 0x00, 0xAB, 0, 0, 1, 0xB5, 0x11]);
        }
        s.extend(pes(0xE0, None, 3_000 * i, &body, bounded));
        s.extend(pack(0));
        s.extend(pes(
            0xBD,
            Some(0x80),
            3_000 * i + 7,
            &video[..video.len() / 3],
            true,
        ));
        if i % 7 == 3 {
            s.extend(pes(0xBD, Some(0x20), 3_000 * i, &[9; 40], true));
            s.extend([0x12, 0x34, 0x00]);
        }
    }
    s.extend(pack(1));
    s.extend(pes(0xE0, None, 999_999, &[0x55; 3_000], false));
    s
}

fn demux_in_feeds(stream: &[u8], step: usize) -> (Vec<PsPacket>, u64) {
    let mut d = PsDemuxer::new();
    let mut out = Vec::new();
    for (i, chunk) in stream.chunks(step).enumerate() {
        out.extend(d.feed_at(1_000 + (i * step) as u64, chunk));
    }
    out.extend(d.flush());
    let lost = lost(&d);
    (out, lost)
}

// A bounded PES of stream `id`, no PTS, carrying `es`.
fn pes(id: u8, es: &[u8]) -> Vec<u8> {
    let len = (3 + es.len()) as u16;
    [&[0, 0, 1, id][..], &len.to_be_bytes(), &[0x80, 0, 0], es].concat()
}

fn lost(d: &PsDemuxer) -> u64 {
    d.lost_packets().load(std::sync::atomic::Ordering::Relaxed)
}

// Parsing in place (and completing carried units a step at a time) yields exactly the
// packets one whole buffer does, provenance included, at every feed split.
#[test]
fn feed_splits_yield_the_same_packets_as_one_buffer() {
    let stream = mixed_program_stream();
    let key = |p: &PsPacket| {
        (
            p.stream_id,
            p.sub_stream_id,
            p.pts,
            p.dts,
            p.data.clone(),
            p.source,
        )
    };
    let whole: Vec<_> = demux_in_feeds(&stream, stream.len())
        .0
        .iter()
        .map(key)
        .collect();
    assert!(whole.len() > 120, "{} packets", whole.len());
    assert!(
        whole
            .iter()
            .any(|p| p.4.windows(4).any(|w| w == [0, 0, 1, 0xB5]))
    );
    for step in [1, 3, 14, 100, 2047, 2048, 4099, 65_536, 70_001] {
        let split: Vec<_> = demux_in_feeds(&stream, step).0.iter().map(key).collect();
        assert!(split == whole, "step {step}");
    }
}

// `nav_pack` with the DSI fields that place a VOBU: its end, and for an interleaved unit
// its category, the unit's end and the start of the program's next unit (all relative).
fn nav_pack_ilvu(
    sector: u64,
    cell: (u16, u8),
    (start, end): (u32, u32),
    vobu_ea: u32,
    (category, ilvu_ea, next): (u16, u32, u32),
) -> [PsPacket; 2] {
    let [pci, mut dsi] = nav_pack(sector * SECTOR, cell, start, end);
    dsi.data.resize(43, 0);
    dsi.data[9..13].copy_from_slice(&vobu_ea.to_be_bytes());
    dsi.data[33..35].copy_from_slice(&category.to_be_bytes());
    dsi.data[35..39].copy_from_slice(&ilvu_ea.to_be_bytes());
    dsi.data[39..43].copy_from_slice(&next.to_be_bytes());
    [pci, dsi]
}

// An interleaved unit (bit 14) that opens at this VOBU (bit 13).
const UNIT_START: u16 = 0x6000;

fn one_extent(sectors: u32) -> VobuNav {
    VobuNav::new(&[extent(0, sectors)])
}

#[test]
fn a_lost_first_nav_does_not_latch_the_other_program() {
    let (a, b) = ((1, 1), (2, 1));
    let mut nav = one_extent(20);
    // A's first navigation pack is unreadable; its video follows.
    let mut packets = vec![video(SECTOR, 100)];
    packets.extend(nav_pack_ilvu(3, b, (0, 900), 0, (UNIT_START, 2, 6)));
    packets.push(video(4 * SECTOR, 200));
    packets.extend(nav_pack_ilvu(6, a, (900, 1800), 0, (UNIT_START, 2, 6)));
    packets.push(video(7 * SECTOR, 300));
    packets.extend(nav_pack_ilvu(9, b, (900, 1800), 0, (UNIT_START, 2, 6)));
    packets.push(video(10 * SECTOR, 400));
    assert_eq!(kept(&mut nav, packets), vec![100, 300]);
}

// The middle VOBU's navigation pack is unreadable: the third one's start is missing time
// on the same clock, not a new clock.
#[test]
fn a_lost_nav_pack_leaves_its_gap() {
    let cell = (1, 1);
    let mut nav = one_extent(9);
    let mut packets = Vec::new();
    packets.extend(nav_pack_ilvu(0, cell, (0, 900), 2, (0, 0, 0)));
    packets.push(video(SECTOR, 100));
    packets.push(video(4 * SECTOR, 1_000));
    packets.extend(nav_pack_ilvu(6, cell, (1_800, 2_700), 2, (0, 0, 0)));
    packets.push(video(7 * SECTOR, 1_900));
    assert_eq!(kept(&mut nav, packets), vec![100, 1_000, 1_900]);
    assert_eq!(nav.joins, 0);
}

#[test]
fn malformed_pes_packets_are_counted() {
    // PES_header_data_length 32 in a packet 4 bytes long.
    let bad = [0x00, 0x00, 0x01, 0xC0, 0x00, 0x04, 0x80, 0x00, 0x20, 0xAA];
    let data = [bad, bad].concat();
    let (_, events) = crate::testlog::capture(|| {
        let mut d = PsDemuxer::new();
        let mut out = d.feed(&data);
        out.extend(d.flush());
        out
    });
    let first = events
        .iter()
        .filter(|e| e.message().contains("counted until EOF"))
        .count();
    assert_eq!(first, 1);
    assert!(events.iter().any(|e| e.field("packets") == Some("2")));
}

// The map is skipped by its length: a start code inside it is not a packet.
#[test]
fn packets_inside_the_program_stream_map_are_not_parsed() {
    let psm = [
        0, 0, 1, 0xBC, 0, 11, 0, 0, 1, 0xC0, 0, 5, 0x80, 0, 0, 0x33, 0x44,
    ];
    let real = [0, 0, 1, 0xC0, 0, 5, 0x80, 0, 0, 0x11, 0x22];
    let mut d = PsDemuxer::new();
    let out = d.feed(&[&psm[..], &real].concat());
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data, vec![0x11, 0x22]);
    assert_eq!(d.psm(), Some(&psm[..]));
}

// A system header is waited for in full, never stepped into.
#[test]
fn a_split_system_header_is_not_parsed_as_packets() {
    let mut header = vec![
        0, 0, 1, 0xBB, 0, 32, 0, 0, 1, 0xC0, 0, 5, 0x80, 0, 0, 0x33, 0x44,
    ];
    header.resize(6 + 32, 0xAA);
    let mut d = PsDemuxer::new();
    assert!(d.feed(&header[..6 + 16]).is_empty());
    let mut rest = header[6 + 16..].to_vec();
    rest.extend(pes(0xC0, &[0x11, 0x22]));
    let out = d.feed(&rest);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data, vec![0x11, 0x22]);
}

// A navigation pack missing from a contiguous run of one program's units: the interleave
// flags alone do not make the next unit another program's.
#[test]
fn a_lost_first_nav_keeps_contiguous_units() {
    let cell = (1, 1);
    let mut nav = one_extent(9);
    let mut packets = vec![video(SECTOR, 100)];
    packets.extend(nav_pack_ilvu(3, cell, (900, 1_800), 0, (UNIT_START, 2, 3)));
    packets.push(video(4 * SECTOR, 1_000));
    packets.extend(nav_pack_ilvu(
        6,
        cell,
        (1_800, 2_700),
        0,
        (UNIT_START, 2, 3),
    ));
    packets.push(video(7 * SECTOR, 1_900));
    assert_eq!(kept(&mut nav, packets), vec![100, 1_000, 1_900]);
}

// A PES short of its length at the end of the title is lost content and is said so; a
// probe stops anywhere, so there it is not.
#[test]
fn a_packet_cut_short_at_the_end_is_reported() {
    let head = [
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x0A, 0x80, 0x00, 0x00, 0xAA, 0xBB,
    ];
    let mut d = PsDemuxer::new();
    assert!(d.feed_at(0, &head).is_empty());
    let (out, events) = crate::testlog::capture(|| d.flush());
    assert!(out.is_empty());
    let cut: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("cut short"))
        .collect();
    assert_eq!(cut.len(), 1, "{events:?}");
    assert_eq!(cut[0].field("bytes"), Some("11"));
    assert!(events.iter().any(|e| e.field("packets") == Some("1")));
    assert_eq!(lost(&d), 1);

    let mut probe = PsDemuxer::new();
    assert!(probe.feed(&head).is_empty());
    let (_, events) = crate::testlog::capture(|| probe.flush());
    assert!(events.is_empty(), "{events:?}");
    assert_eq!(lost(&probe), 0);
}

// A header that waits for bytes that never come takes the packets behind it with it.
#[test]
fn packets_behind_an_unfinished_header_at_the_end_are_reported() {
    for id in [0xBB, 0xBC, 0xBE] {
        let hidden = [
            0, 0, 1, id, 0xFF, 0xFF, 0xE1, 0xE1, 0, 0, 1, 0xC0, 0, 5, 0x80, 0, 0, 0x11, 0x22,
        ];
        let mut d = PsDemuxer::new();
        assert!(d.feed_at(0, &hidden).is_empty());
        let (out, events) = crate::testlog::capture(|| d.flush());
        assert!(out.is_empty());
        let warned = events
            .iter()
            .filter(|e| {
                e.level == tracing::Level::WARN && e.message().contains("unfinished header")
            })
            .count();
        assert_eq!(warned, 1, "{events:?}");
        assert!(events.iter().any(|e| e.field("packets") == Some("1")));

        // A header cut off with nothing behind it, and a probe, are not reported.
        let mut bare = PsDemuxer::new();
        assert!(
            bare.feed_at(0, &[0, 0, 1, id, 0, 32, 0xAA, 0xAA])
                .is_empty()
        );
        let (_, events) = crate::testlog::capture(|| bare.flush());
        assert!(events.is_empty(), "{events:?}");
        let mut probe = PsDemuxer::new();
        assert!(probe.feed(&hidden).is_empty());
        let (_, events) = crate::testlog::capture(|| probe.flush());
        assert!(events.is_empty(), "{events:?}");
    }
}

// The pack lost where the title leaves a cell out does not keep that cell's time.
#[test]
fn a_lost_nav_pack_does_not_keep_a_cut_cells_time() {
    let mut nav = VobuNav::new(&[extent(0, 6), extent(20, 3)]);
    let mut packets = Vec::new();
    packets.extend(nav_pack_ilvu(0, (1, 1), (0, 900), 2, (0, 0, 0)));
    packets.push(video(SECTOR, 100));
    packets.extend(nav_pack_ilvu(6, (1, 3), (5_000, 5_900), 2, (0, 0, 0)));
    packets.push(video(7 * SECTOR, 5_050));
    assert_eq!(kept(&mut nav, packets), vec![100, 950]);
    assert_eq!(nav.joins, 1);
    assert!(nav.take_join());
}

// A pack lost at a cell change between interleaved units cut nothing: its time is kept.
#[test]
fn a_lost_nav_pack_at_an_interleaved_cell_change_leaves_its_gap() {
    let mut nav = VobuNav::new(&[extent(0, 6), extent(20, 3)]);
    let mut packets = Vec::new();
    packets.extend(nav_pack_ilvu(0, (1, 1), (0, 900), 2, (0, 0, 0)));
    packets.push(video(SECTOR, 100));
    packets.extend(nav_pack_ilvu(6, (1, 2), (1_800, 2_700), 2, (0, 0, 0)));
    packets.push(video(7 * SECTOR, 1_850));
    assert_eq!(kept(&mut nav, packets), vec![100, 1_850]);
    assert_eq!(nav.joins, 0);
}

// The middle VOBU keeps its DSI but loses its PCI: its time is missing from the clock.
#[test]
fn a_lost_pci_leaves_its_gap() {
    let cell = (1, 1);
    let mut nav = one_extent(9);
    let mut packets = Vec::new();
    packets.extend(nav_pack_ilvu(0, cell, (0, 900), 2, (0, 0, 0)));
    packets.push(video(SECTOR, 100));
    let [_, dsi] = nav_pack_ilvu(3, cell, (900, 1_800), 2, (0, 0, 0));
    packets.push(dsi);
    packets.push(video(4 * SECTOR, 1_000));
    packets.extend(nav_pack_ilvu(6, cell, (1_800, 2_700), 2, (0, 0, 0)));
    packets.push(video(7 * SECTOR, 1_900));
    assert_eq!(kept(&mut nav, packets), vec![100, 1_000, 1_900]);
    assert_eq!(nav.joins, 0);
}

#[test]
fn packets_behind_a_header_with_a_damaged_length_are_counted() {
    let packet = [0, 0, 1, 0xC0, 0, 5, 0x80, 0, 0, 0x11, 0x22];
    let next = pes(0xC0, &[0x33, 0x44]);
    let lost_behind = |id: u8, body: &[u8]| {
        let mut data = vec![0, 0, 1, id];
        data.extend_from_slice(&(body.len() as u16).to_be_bytes());
        data.extend_from_slice(body);
        data.extend_from_slice(&next);
        let mut d = PsDemuxer::new();
        let out = d.feed_at(0, &data);
        assert_eq!(out.len(), 1, "id {id:#04x}");
        assert_eq!(out[0].data, [0x33, 0x44]);
        lost(&d)
    };
    let swallowed = [&SWALLOW_PACK[..], &packet].concat();
    for id in [0xBB, 0xBC, 0xBE] {
        assert_eq!(lost_behind(id, &swallowed), 1, "id {id:#04x}");
    }
    assert_eq!(lost_behind(0xBC, &packet), 0);
    assert_eq!(lost_behind(0xBE, &packet), 0);
    assert_eq!(lost_behind(0xBE, &[0xFF; 25]), 0);
    let dvd_system_header = [
        0x80, 0xC4, 0xE1, 0x04, 0xE1, 0x7F, 0xB9, 0xE0, 0xE8, 0xB8, 0xC0, 0x20, 0xBD, 0xE0, 0x3A,
        0xBF, 0xE0, 0x02,
    ];
    assert_eq!(lost_behind(0xBB, &dvd_system_header), 0);
    // A padding length 16 bytes too long stops two bytes into the next packet's start code.
    let mut data = vec![0, 0, 1, 0xBE, 0, 24];
    data.extend_from_slice(&[0xFF; 8]);
    data.extend_from_slice(&SWALLOW_PACK);
    data.extend_from_slice(&[0, 0]);
    data.extend_from_slice(&[1, 0xC0, 0, 5, 0x80, 0, 0, 0x33, 0x44]);
    let mut d = PsDemuxer::new();
    d.feed_at(0, &data);
    d.flush();
    assert_eq!(lost(&d), 1);
}

// A padding packet of length 0 ends where its own length field would start the next pack.
#[test]
fn a_zero_length_padding_packet_against_a_pack_is_harmless() {
    let mut data = vec![0, 0, 1, 0xBE];
    data.extend_from_slice(&SWALLOW_PACK);
    data.extend(pes(0xC0, &[0x11, 0x22]));
    let mut d = PsDemuxer::new();
    assert_eq!(d.feed_at(0, &data).len(), 1);
    assert_eq!(lost(&d), 0);
}

// --- Packets whose damaged length took in the packs behind them ---

const SWALLOW_PACK: [u8; 14] = [0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 0, 0, 3, 0xF8];

// A 2048-byte pack of one packet: `sub`, then `fill` to the end.
fn dvd_pack(id: u8, sub: &[u8], fill: u8) -> Vec<u8> {
    let mut p = SWALLOW_PACK.to_vec();
    p.extend_from_slice(&[0, 0, 1, id, 0x07, 0xEC, 0x81, 0, 0]);
    p.extend_from_slice(sub);
    p.resize(2048, fill);
    p
}

// The packets and loss count of `data`, the same however it is fed.
fn demux_any_way(data: &[u8]) -> (Vec<PsPacket>, u64) {
    let (out, lost) = demux_in_feeds(data, data.len());
    let datas = |p: &[PsPacket]| p.iter().map(|p| p.data.clone()).collect::<Vec<_>>();
    for step in [1, 7, 100, 2048] {
        let (other, other_lost) = demux_in_feeds(data, step);
        assert!(datas(&other) == datas(&out), "feeds of {step}");
        assert_eq!(other_lost, lost, "feeds of {step}");
    }
    (out, lost)
}

// Each packet's length, and its one fill value.
fn fills(packets: &[PsPacket]) -> Vec<(usize, u8)> {
    packets
        .iter()
        .map(|p| {
            let first = p.data.first().copied().unwrap_or(0);
            assert!(p.data.iter().all(|&b| b == first), "foreign bytes");
            (p.data.len(), first)
        })
        .collect()
}

#[test]
fn a_video_packet_that_swallowed_packs_gives_them_back() {
    let mut data = [0x11, 0x22, 0x33, 0x44]
        .map(|f| dvd_pack(0xE0, &[], f))
        .concat();
    data[18] = 0x17; // the first packet's length now runs to the fourth pack
    let (out, lost) = demux_any_way(&data);
    assert_eq!(
        fills(&out),
        [(2025, 0x11), (2025, 0x22), (2025, 0x33), (2025, 0x44)]
    );
    assert_eq!(lost, 1);
}

#[test]
fn an_audio_packet_that_swallowed_packs_gives_them_back() {
    for sub_id in [0x80, 0xA0] {
        let sub = [sub_id, 1, 0, 1];
        let mut data = [0x11, 0x22, 0x33, 0x44]
            .map(|f| dvd_pack(0xBD, &sub, f))
            .concat();
        data[18] = 0x17;
        let (out, lost) = demux_any_way(&data);
        assert_eq!(
            fills(&out),
            [(2021, 0x11), (2021, 0x22), (2021, 0x33), (2021, 0x44)],
            "sub-stream {sub_id:#04x}"
        );
        assert_eq!(lost, 1);

        // The same with the first pack ending in a padding packet.
        let mut first = SWALLOW_PACK.to_vec();
        first.extend_from_slice(&[0, 0, 1, 0xBD, 0x07, 0x73, 0x81, 0, 0]);
        first.extend_from_slice(&sub);
        first.resize(first.len() + 1900, 0x11);
        first.extend_from_slice(&[0, 0, 1, 0xBE, 0, 115]);
        first.resize(2048, 0xFF);
        data[..2048].copy_from_slice(&first);
        data[18] = 0x17;
        let (out, lost) = demux_any_way(&data);
        assert_eq!(
            fills(&out),
            [(1900, 0x11), (2021, 0x22), (2021, 0x33), (2021, 0x44)],
            "sub-stream {sub_id:#04x}, padded"
        );
        assert_eq!(lost, 1);
    }
}

#[test]
fn a_navigation_packet_that_swallowed_packs_is_counted() {
    let mut data = SWALLOW_PACK.to_vec();
    data.extend_from_slice(&[0, 0, 1, 0xBB, 0, 18]);
    data.extend_from_slice(&[
        0x80, 0xC4, 0xE1, 0x04, 0xE1, 0x7F, 0xB9, 0xE0, 0xE8, 0xB8, 0xC0, 0x20, 0xBD, 0xE0, 0x3A,
        0xBF, 0xE0, 0x02,
    ]);
    // PCI, whose length 0x03D4 is damaged to 0x13D4, then DSI.
    data.extend_from_slice(&[0, 0, 1, 0xBF, 0x13, 0xD4]);
    data.resize(data.len() + 980, 0);
    data.extend_from_slice(&[0, 0, 1, 0xBF, 0x03, 0xFA]);
    data.resize(data.len() + 1018, 0);
    data.extend(dvd_pack(0xE0, &[], 0x22));
    data.extend(dvd_pack(0xE0, &[], 0x33));
    let (out, lost) = demux_any_way(&data);
    let video: Vec<PsPacket> = out.into_iter().filter(|p| p.stream_id == 0xE0).collect();
    assert_eq!(fills(&video), [(2025, 0x22), (2025, 0x33)]);
    assert_eq!(lost, 1);
}

// A pack header's bytes inside a whole private packet are its data, not damage.
#[test]
fn a_pack_pattern_inside_private_data_is_no_damage() {
    let next = pes(0xC0, &[0x33, 0x44]);
    let inner = pes(0xC0, &[0x11, 0x22]);
    let held = [&SWALLOW_PACK[..], &inner].concat();
    // Private stream 2, and private stream 1 behind a sub-stream header.
    let subbed = [&[0x81, 0, 0, 0x80, 1, 0, 1][..], &SWALLOW_PACK, &[0x55; 20]].concat();
    for (id, body) in [(0xBF, held), (0xBD, subbed)] {
        let mut data = vec![0, 0, 1, id];
        data.extend_from_slice(&(body.len() as u16).to_be_bytes());
        data.extend_from_slice(&body);
        data.extend_from_slice(&next);
        let (out, lost) = demux_any_way(&data);
        assert_eq!(out.len(), 2, "id {id:#04x}");
        if id == 0xBF {
            assert_eq!(out[0].data, body);
        } else {
            assert!(out[0].data.ends_with(&body[7..]), "id {id:#04x}");
        }
        assert_eq!(out[1].data, [0x33, 0x44]);
        assert_eq!(lost, 0);
    }
}

#[test]
fn nested_damaged_lengths_do_not_multiply_memory() {
    let unit = [&SWALLOW_PACK[..], &[0, 0, 1, 0xE0, 0xFF, 0xFF, 0x80, 0, 0]].concat();
    let data = unit.repeat(4000);
    let mut d = PsDemuxer::new();
    let mut out = d.feed_at(0, &data);
    out.extend(d.flush());
    let held: usize = out.iter().map(|p| p.data.capacity()).sum();
    assert!(
        held <= data.len(),
        "{held} bytes held for {} fed",
        data.len()
    );
}

// A start code whose code byte is the first 0 of the next one does not hide the pack header.
#[test]
fn a_video_packet_ending_in_a_split_start_code_ends_at_the_pack() {
    let unbounded = [
        &[0, 0, 1, 0xE0, 0, 0, 0x80, 0, 0, 0xAA, 0, 0, 1][..],
        &SWALLOW_PACK,
        &[0, 0, 1, 0xE0, 0, 5, 0x80, 0, 0, 0x11, 0x22],
    ]
    .concat();
    let (out, _) = demux_any_way(&unbounded);
    assert_eq!(out[0].data, [0xAA, 0, 0, 1]);
    assert_eq!(out[1].data, [0x11, 0x22]);

    let mut data = [0x11, 0x22, 0x33].map(|f| dvd_pack(0xE0, &[], f)).concat();
    data[2045..2048].copy_from_slice(&[0, 0, 1]);
    data[18] = 0x17;
    let (out, _) = demux_any_way(&data);
    assert_eq!(out[0].data.len(), 2025);
    assert!(out[0].data.ends_with(&[0, 0, 1]));
}

// A damaged length that runs past the end of the input does not take the packs behind it.
#[test]
fn a_damaged_length_at_the_end_gives_the_packs_back() {
    for (id, sub, len) in [(0xE0, &[][..], 2025), (0xBD, &[0x80, 1, 0, 1][..], 2021)] {
        let mut data = [0x11, 0x22, 0x33, 0x44]
            .map(|f| dvd_pack(id, sub, f))
            .concat();
        data[18] = 0xF7;
        let (out, lost) = demux_any_way(&data);
        assert_eq!(
            fills(&out),
            [(len, 0x11), (len, 0x22), (len, 0x33), (len, 0x44)],
            "id {id:#04x}"
        );
        assert_eq!(lost, 1, "id {id:#04x}");
    }

    let mut data = SWALLOW_PACK.to_vec();
    data.extend_from_slice(&[0, 0, 1, 0xBB, 0, 18]);
    data.extend_from_slice(&[
        0x80, 0xC4, 0xE1, 0x04, 0xE1, 0x7F, 0xB9, 0xE0, 0xE8, 0xB8, 0xC0, 0x20, 0xBD, 0xE0, 0x3A,
        0xBF, 0xE0, 0x02,
    ]);
    // PCI, whose length 0x03D4 is damaged to 0xF3D4, then DSI.
    data.extend_from_slice(&[0, 0, 1, 0xBF, 0xF3, 0xD4]);
    data.resize(data.len() + 980, 0);
    data.extend_from_slice(&[0, 0, 1, 0xBF, 0x03, 0xFA]);
    data.resize(data.len() + 1018, 0);
    data.extend(dvd_pack(0xE0, &[], 0x22));
    data.extend(dvd_pack(0xE0, &[], 0x33));
    let (out, lost) = demux_any_way(&data);
    let video: Vec<PsPacket> = out.into_iter().filter(|p| p.stream_id == 0xE0).collect();
    assert_eq!(fills(&video), [(2025, 0x22), (2025, 0x33)]);
    assert_eq!(lost, 1);
}

// A cell of 12 sectors in an interleaved block: this program's units at 0 and 6, the other's at
// 3 and 9, three sectors each, with a picture in the second and third sector of each.
fn two_programs(unreadable: &[u64]) -> (Vec<u64>, u64) {
    let mut packets = Vec::new();
    for (sector, vob, time) in [(0, 1, 0), (3, 2, 0), (6, 1, 900), (9, 2, 900)] {
        if !unreadable.contains(&sector) {
            packets.extend(nav_pack_ilvu(
                sector,
                (vob, 1),
                (time, time + 900),
                2,
                (UNIT_START, 2, 6),
            ));
        }
        for k in [1, 2] {
            packets.push(video((sector + k) * SECTOR, sector * 100 + k));
        }
    }
    let mut nav = one_extent(12);
    let kept = kept(&mut nav, packets);
    (kept, nav.dropped_vobus)
}

// A picture's time here is its unit's sector times 100, and 1 or 2.
#[test]
fn a_lost_nav_pack_does_not_change_which_programs_units_are_kept() {
    let ours = vec![1, 2, 601, 602];
    assert_eq!(two_programs(&[]), (ours.clone(), 2));
    assert_eq!(two_programs(&[3]), (ours.clone(), 2), "the other's pack");
    assert_eq!(two_programs(&[6]), (ours.clone(), 2), "our own pack");
    assert_eq!(two_programs(&[3, 6]), (ours, 2), "both");
}

// The pack of a VOBU further into our own unit is unreadable: the unit goes on to its end, and
// what follows is the other program's until our next unit.
#[test]
fn a_lost_nav_pack_inside_our_unit_keeps_the_unit() {
    let cell = (1, 1);
    let mut nav = one_extent(12);
    let mut packets = Vec::new();
    packets.extend(nav_pack_ilvu(0, cell, (0, 900), 1, (UNIT_START, 3, 8)));
    packets.extend([1, 3, 5, 7, 9].map(|s| video(s * SECTOR, s)));
    assert_eq!(kept(&mut nav, packets), vec![1, 3, 9]);
}

// Both the cell's first navigation pack and its next unit's are unreadable: nothing tells whose
// the pictures behind the other program's unit are.
#[test]
fn pictures_of_an_unknown_program_are_reported_once() {
    let mut nav = one_extent(18);
    let mut packets = vec![video(SECTOR, 1)];
    packets.extend(nav_pack_ilvu(3, (2, 1), (0, 900), 2, (UNIT_START, 2, 6)));
    packets.extend([4, 7, 8].map(|s| video(s * SECTOR, s)));
    packets.extend(nav_pack_ilvu(
        9,
        (2, 1),
        (900, 1_800),
        2,
        (UNIT_START, 2, 6),
    ));
    packets.extend([10, 13].map(|s| video(s * SECTOR, s)));
    let (out, events) = crate::testlog::capture(|| kept(&mut nav, packets));
    assert_eq!(out, vec![1]);
    let reported = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("names the program"))
        .count();
    assert_eq!(reported, 1, "{events:?}");
}

// 300 VOBUs that each claim 13 hours from time 0.
#[test]
fn the_clock_shift_is_bounded() {
    let mut nav = one_extent(400);
    let mut packets = Vec::new();
    for sector in 0..300 {
        packets.extend(nav_pack(sector * SECTOR, (1, 1), 0, u32::MAX));
    }
    packets.push(video(300 * SECTOR, 0));
    assert_eq!(kept(&mut nav, packets), vec![1u64 << 40]);
}

// --- Bytes between packets ---

#[test]
fn what_a_length_damaged_too_short_leaves_behind_is_one_loss() {
    let mut data = [0x11, 0x22, 0x33].map(|f| dvd_pack(0xE0, &[], f)).concat();
    data[18] = 0x00; // 0x07EC is now 0x00EC
    let (out, lost) = demux_any_way(&data);
    assert_eq!(fills(&out), [(233, 0x11), (2025, 0x22), (2025, 0x33)]);
    assert_eq!(lost, 1);

    // The bytes left behind hold start codes of the video.
    data[1000..1008].copy_from_slice(&[0, 0, 1, 0x05, 0, 0, 1, 0xB5]);
    let (out, lost) = demux_any_way(&data);
    assert_eq!(fills(&out), [(233, 0x11), (2025, 0x22), (2025, 0x33)]);
    assert_eq!(lost, 1);
}

#[test]
fn a_packet_whose_start_code_is_damaged_is_one_loss() {
    let mut data = [0x11, 0x22, 0x33]
        .map(|f| dvd_pack(0xBD, &[0x80, 1, 0, 1], f))
        .concat();
    data[2048 + 16] = 3; // 00 00 03 BD
    let (out, lost) = demux_any_way(&data);
    assert_eq!(fills(&out), [(2021, 0x11), (2021, 0x33)]);
    assert_eq!(lost, 1);
}

#[test]
fn bytes_that_are_no_packets_loss_are_not_counted() {
    let pack = dvd_pack(0xE0, &[], 0x11);
    let sector = [
        mpeg1_pack(0),
        mpeg1_packet(0xE0, &[0x0F], &[0x11; 100]),
        vec![0x55; 24],
    ]
    .concat();
    let rows: [(&str, Vec<u8>); 5] = [
        ("the sector headers of a Video CD", sector.repeat(3)),
        (
            "ahead of the first unit",
            [&[0x47; 300][..], &pack[..]].concat(),
        ),
        ("zeros", [&pack[..], &[0; 300], &pack].concat()),
        ("behind the last unit", [&pack[..], &[0x47; 300]].concat()),
        (
            "a packet of a kind not carried",
            [&pack[..], &[0, 0, 1, 0xF0, 0, 4, 1, 2, 3, 4], &pack].concat(),
        ),
    ];
    for (row, data) in rows {
        let (out, lost) = demux_any_way(&data);
        assert!(!out.is_empty(), "{row}");
        assert_eq!(lost, 0, "{row}");
    }
}

// The run of packs that a damaged length took in may end in padding or hold a blanked sector.
#[test]
fn zeros_behind_swallowed_packs_do_not_hide_them() {
    let sub = [0x80, 1, 0, 1];
    let mut data = [0x11, 0x22, 0x33, 0x44]
        .map(|f| dvd_pack(0xBD, &sub, f))
        .concat();
    data[18] = 0xF7;
    data.extend_from_slice(&PROGRAM_END);
    for zeros in [0, 1, 2, 3, 2044] {
        let padded = [&data[..], &vec![0; zeros]].concat();
        let (out, lost) = demux_any_way(&padded);
        assert_eq!(
            fills(&out),
            [(2021, 0x11), (2021, 0x22), (2021, 0x33), (2021, 0x44)],
            "{zeros} zeros"
        );
        assert_eq!(lost, 1, "{zeros} zeros");
    }

    // The length now runs to the fourth pack, and the third or the second sector is blank.
    data[18] = 0x17;
    for (blank, left) in [(2, 0x22), (1, 0x33)] {
        let mut data = data.clone();
        data[blank * 2048..(blank + 1) * 2048].fill(0);
        let (out, lost) = demux_any_way(&data);
        let want = match blank {
            2 => vec![(2021, 0x11), (2021, left), (2021, 0x44)],
            // Zeros right behind a packet look like its own.
            _ => vec![(2021 + 2048, 0x11), (2021, left), (2021, 0x44)],
        };
        let got: Vec<(usize, u8)> = out.iter().map(|p| (p.data.len(), p.data[0])).collect();
        assert_eq!(got, want, "sector {blank}");
        assert_eq!(lost, 1, "sector {blank}");
    }
}

// --- The program stream map ---

fn language_map(lang: &str) -> Vec<u8> {
    let entry = crate::mpg::pack::PsmEntry {
        stream_type: 0x04,
        stream_id: 0xC0,
        descriptors: crate::mpg::pack::iso639_descriptor(lang)
            .expect("three letters")
            .to_vec(),
    };
    crate::mpg::pack::psm(&[], &[entry]).expect("a map")
}

#[test]
fn a_map_ends_an_unbounded_packet() {
    let map = language_map("eng");
    let data = [
        &[0, 0, 1, 0xE0, 0, 0, 0x80, 0, 0, 0xAA][..],
        &map[..],
        &SWALLOW_PACK,
    ]
    .concat();
    for step in [1, 7, data.len()] {
        let mut d = PsDemuxer::new();
        let out: Vec<PsPacket> = data.chunks(step).flat_map(|c| d.feed(c)).collect();
        assert_eq!(out.len(), 1, "feeds of {step}");
        assert_eq!(out[0].data, [0xAA], "feeds of {step}");
        assert_eq!(d.psm(), Some(&map[..]), "feeds of {step}");
    }
}

#[test]
fn a_damaged_map_gives_way_to_a_good_one() {
    let (good, other) = (language_map("eng"), language_map("fra"));
    let mut bad = good.clone();
    let at = bad.len() - 6; // the last byte of the language
    bad[at] ^= 1;
    let kept = |maps: &[&[u8]]| {
        let mut d = PsDemuxer::new();
        d.feed(&maps.concat());
        d.psm().map(<[u8]>::to_vec)
    };
    assert_eq!(kept(&[&bad, &good, &other]), Some(good.clone()));
    assert_eq!(kept(&[&good, &bad, &other]), Some(good));
    assert_eq!(kept(&[&bad]), Some(bad));
}
