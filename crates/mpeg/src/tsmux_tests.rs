use super::*;

// The origin headroom, and in 90 kHz ticks: the seeding frame's encoded PTS.
const ORIGIN_HEADROOM_NS: i64 = 1_000_000_000;
const H: u64 = ORIGIN_HEADROOM_NS as u64 * 9 / 100_000;

use crate::consts::BD_SOURCE_PACKET_BYTES;
const VIDEO_PID: u16 = 0x1011;

/// Parsed BD-TS packet (192 bytes total: 4 TP_extra + 4 TS header + 184 body).
struct TsPacket {
    /// TP_extra_header arrival_time_stamp (low 30 bits).
    ats: u32,
    pid: u16,
    pusi: bool,
    cc: u8,
    /// Adaptation field body (length byte stripped) when present.
    af: Option<Vec<u8>>,
    /// Payload bytes (after AF, if any).
    payload: Vec<u8>,
}

/// Walk 192-byte BD-TS packets.
fn parse_bd_ts(buf: &[u8]) -> Vec<TsPacket> {
    assert_eq!(
        buf.len() % BD_SOURCE_PACKET_BYTES,
        0,
        "a short or long packet"
    );
    let mut out = Vec::new();
    for chunk in buf.chunks(BD_SOURCE_PACKET_BYTES) {
        // Skip TP_extra_header (4 bytes), parse TS header.
        let h = &chunk[4..];
        assert_eq!(h[0], 0x47, "bad sync byte");
        let pusi = (h[1] & 0x40) != 0;
        let pid = (((h[1] & 0x1F) as u16) << 8) | h[2] as u16;
        let afc = (h[3] >> 4) & 0x03;
        let cc = h[3] & 0x0F;
        let body = &h[4..]; // 184 bytes

        let (af, payload) = match afc {
            0b01 => (None, body.to_vec()),
            0b11 => {
                let af_len = body[0] as usize;
                let af_body = body[1..1 + af_len].to_vec();
                let payload = body[1 + af_len..].to_vec();
                (Some(af_body), payload)
            }
            0b10 => {
                let af_len = body[0] as usize;
                (Some(body[1..1 + af_len].to_vec()), Vec::new())
            }
            _ => (None, Vec::new()),
        };

        out.push(TsPacket {
            ats: u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) & 0x3FFF_FFFF,
            pid,
            pusi,
            cc,
            af,
            payload,
        });
    }
    out
}

// The BD-TS packets written for `pids`: `feed`'s frames, then finish.
fn muxed(pids: &[u16], feed: impl FnOnce(&mut TsMuxer<&mut Vec<u8>>)) -> Vec<TsPacket> {
    let mut sink = Vec::new();
    let mut mux = TsMuxer::new(&mut sink, pids);
    feed(&mut mux);
    mux.finish().unwrap();
    parse_bd_ts(&sink)
}

/// Build a fake HEVC NAL with a 4-byte length prefix.
/// nal_type=19/20 are IDR; 1 is non-key (TRAIL_N/R).
fn fake_hevc_nal(nal_type: u8, body_len: usize) -> Vec<u8> {
    let mut nal = Vec::with_capacity(2 + body_len);
    // 2-byte NAL header: forbidden_zero(1)=0 | nal_unit_type(6) | layer_id(6)=0 | tid_plus1(3)=1
    nal.push((nal_type & 0x3F) << 1);
    nal.push(0x01);
    for i in 0..body_len {
        nal.push((i & 0xFF) as u8);
    }
    let mut framed = Vec::with_capacity(4 + nal.len());
    framed.extend_from_slice(&(nal.len() as u32).to_be_bytes());
    framed.extend_from_slice(&nal);
    framed
}

#[test]
fn rai_clear_on_non_keyframe_pes() {
    let packets = muxed(&[VIDEO_PID], |mux| {
        let idr = fake_hevc_nal(19, 100);
        mux.write_frame(0, 0, true, &idr).unwrap();
        let p = fake_hevc_nal(1, 100);
        mux.write_frame(0, 41_000_000, false, &p).unwrap();
    });
    // Second PUSI packet on the video PID belongs to the non-key frame.
    let pusi_video: Vec<&TsPacket> = packets
        .iter()
        .filter(|p| p.pid == VIDEO_PID && p.pusi)
        .collect();
    assert!(pusi_video.len() >= 2, "two PUSI packets expected");
    let second = pusi_video[1];
    match &second.af {
        None => {}
        Some(af) if af.is_empty() => {} // length=0 case
        Some(af) => assert_eq!(af[0] & 0x40, 0, "RAI must be clear on non-key PES"),
    }
}

#[test]
fn codec_private_is_prepended_to_each_keyframe_without_sets() {
    // Build a minimal hvcC with one recognizable NAL.
    let marker: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];
    let mut hvcc = vec![0u8; 22];
    hvcc.push(1); // numArrays
    hvcc.push(32); // VPS NAL type byte (high bits arbitrary)
    hvcc.extend_from_slice(&1u16.to_be_bytes()); // numNalus
    hvcc.extend_from_slice(&(marker.len() as u16).to_be_bytes());
    hvcc.extend_from_slice(marker);

    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.set_codec_private(0, hvcc).unwrap();
        // Non-IDR before any IDR: should be dropped.
        let p = fake_hevc_nal(1, 50);
        mux.write_frame(0, 0, false, &p).unwrap();
        // IDR: should carry codec_private NALs prepended.
        let idr = fake_hevc_nal(19, 50);
        mux.write_frame(0, 41_000_000, true, &idr).unwrap();
        // A later IDR without sets of its own gets them again.
        mux.write_frame(0, 82_000_000, true, &idr).unwrap();
    });
    // Concatenate all video PID payloads in emission order.
    let video_bytes = reassemble_es(&packets, VIDEO_PID);
    // marker bytes must appear in the stream (codec_private was prepended).
    let pos_marker = video_bytes
        .windows(marker.len())
        .position(|w| w == marker)
        .expect("codec_private marker bytes present in TS payload");
    // Find IDR body byte (0x26 = (19<<1)). pos_idr must be AFTER marker.
    let idr_header = (19u8 << 1) & 0x7E;
    let pos_idr = video_bytes
        .iter()
        .position(|&b| b == idr_header)
        .expect("IDR NAL header present in TS payload");
    assert!(
        pos_marker < pos_idr,
        "codec_private must precede IDR in TS payload"
    );
    let markers = video_bytes.windows(marker.len()).filter(|w| *w == marker);
    assert_eq!(markers.count(), 2, "codec_private before each IDR");
}

#[test]
fn empty_data_keyframe_arms_the_guard_so_later_frames_survive() {
    // An empty-data keyframe must still arm the pre-keyframe guard; otherwise
    // every subsequent non-key frame would be dropped and the track would
    // emit no real frames.
    let packets = muxed(&[VIDEO_PID], |mux| {
        // Keyframe with empty payload (e.g. a frame whose NALs were
        // all stripped upstream) — anchors the stream.
        mux.write_frame(0, 0, true, &[]).unwrap();
        // Now a real non-key frame; it must NOT be dropped.
        let p = fake_hevc_nal(1, 80);
        mux.write_frame(0, 41_000_000, false, &p).unwrap();
    });
    // The non-key frame's NAL body byte (0x02 = (1<<1)) must appear in
    // a video payload — proof it wasn't dropped.
    let video_bytes = reassemble_es(&packets, VIDEO_PID);
    assert!(
        video_bytes
            .windows(4)
            .any(|w| w == [0x00, 0x00, 0x00, 0x01]),
        "later non-key frame must survive after an empty-data keyframe"
    );
}

#[test]
fn non_key_before_first_keyframe_dropped() {
    let mut sink: Vec<u8> = Vec::new();
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
        let p = fake_hevc_nal(1, 80);
        mux.write_frame(0, 0, false, &p).unwrap();
        // The single non-key frame was dropped (no keyframe to anchor), so
        // finish() reports an error instead of a header-only "success".
        let err = mux.finish().unwrap_err();
        assert_eq!(err.downcast::<crate::Error>().unwrap(), crate::Error::Empty);
    }
    // Nothing should be emitted for that PID.
    let packets = parse_bd_ts(&sink);
    assert!(
        !packets.iter().any(|p| p.pid == VIDEO_PID),
        "non-key before first keyframe must be dropped"
    );
}

const AUDIO_PID: u16 = 0x1100;

/// Decode the 33-bit PTS from the first PUSI packet on `pid`. Assumes
/// the PES header carries PTS (flags 0x80 at PES byte 7).
fn first_pts_90k(packets: &[TsPacket], pid: u16) -> u64 {
    let pkt = packets
        .iter()
        .find(|p| p.pid == pid && p.pusi)
        .expect("PUSI packet present");
    // PES payload starts the packet payload: 00 00 01 stream_id len len
    // flags1 flags2 hdr_len then 5 PTS bytes.
    ts33(&pkt.payload[9..14])
}

/// Decode the 33-bit PTS from every PTS-bearing PUSI packet on `pid`, in
/// order — one per single-PES access unit. Continuation PES (no PTS flag)
/// are skipped so only real per-frame timestamps are returned.
fn all_pts_90k(packets: &[TsPacket], pid: u16) -> Vec<u64> {
    packets
        .iter()
        .filter(|p| p.pid == pid && p.pusi)
        .filter(|p| p.payload.len() >= 14 && p.payload[7] & 0x80 != 0)
        .map(|p| ts33(&p.payload[9..14]))
        .collect()
}

#[test]
fn av_offset_preserved_with_audio_before_first_video() {
    // Audio at t=0 before the first video keyframe at t=1s. The FIRST frame of any
    // kind fixes the origin, so audio lands at the headroom and video 90_000 ticks later.
    let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
        // Audio frame first, at t=0 — this seeds the origin.
        mux.write_frame(1, 0, false, &[0x0B, 0x77, 0x00, 0x00])
            .unwrap();
        // Video keyframe at PTS 1s — 1s after the origin.
        let idr = fake_hevc_nal(19, 100);
        mux.write_frame(0, 1_000_000_000, true, &idr).unwrap();
    });
    let video_pts = first_pts_90k(&packets, VIDEO_PID);
    let audio_pts = first_pts_90k(&packets, AUDIO_PID);
    // The leading audio frame seeds the origin one headroom below itself.
    assert_eq!(audio_pts, H, "the first (audio) frame seeds the origin");
    // Video is 1s after the audio ⇒ the audio→video offset is preserved.
    assert_eq!(
        video_pts,
        H + 90_000,
        "video 1s after the origin must stay 90_000 ticks ahead, not collapse to 0"
    );
}

#[test]
fn out_of_range_track_errors() {
    let mut sink: Vec<u8> = Vec::new();
    let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
    let err = mux.write_frame(5, 0, true, &[0xAA]).unwrap_err();
    let want = crate::Error::TrackRange {
        track: 5,
        tracks: 1,
    };
    assert_eq!(err.downcast::<crate::Error>().unwrap(), want);
    let err2 = mux.set_codec_private(5, vec![0u8; 4]).unwrap_err();
    assert_eq!(err2.downcast::<crate::Error>().unwrap(), want);
    assert!(mux.set_video_codec(1, Codec::Mpeg2).is_err(), "no track 1");
    assert!(mux.set_video_codec(0, Codec::Mpeg2).is_ok(), "track 0");
}

/// The ES bytes of every PES on `pid`, concatenated.
fn reassemble_es(packets: &[TsPacket], pid: u16) -> Vec<u8> {
    pes_payloads(packets, pid).concat()
}

/// PTS_DTS_flags of every PUSI PES header on `pid`, in order.
fn pes_pts_flags(packets: &[TsPacket], pid: u16) -> Vec<u8> {
    packets
        .iter()
        .filter(|p| p.pid == pid && p.pusi)
        .map(|p| (p.payload[7] >> 6) & 0x03)
        .collect()
}

// Non-NAL codec (MPEG-2/VC-1) must pass ES through byte-for-byte; the payload is
// length-prefix SHAPED so a wrongly-applied Annex-B conversion is visibly detectable.
#[test]
fn non_nal_video_es_passes_through_unconverted() {
    // 4-byte BE length (6) + 6 payload bytes: exactly what the Annex-B
    // converter looks for, so a wrongly-applied conversion is unmissable.
    let es: Vec<u8> = vec![0x00, 0x00, 0x00, 0x06, 0xB3, 0x12, 0x34, 0x56, 0x78, 0x9A];

    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.set_video_codec(0, Codec::Mpeg2).unwrap();
        mux.write_frame(0, 0, true, &es).unwrap();
    });
    let out = reassemble_es(&packets, VIDEO_PID);
    assert_eq!(
        &out[..es.len()],
        &es[..],
        "non-NAL video ES must be emitted verbatim, start-code-free"
    );
}

// An avcC declaring 2-octet NAL lengths (lengthSizeMinusOne 1) must be converted with
// 2-octet prefixes, not the 4-octet default.
#[test]
fn avcc_nal_length_size_drives_the_annex_b_conversion() {
    let (a, b): (&[u8], &[u8]) = (&[0x65, 0x88, 0x84, 0x21, 0x43], &[0x06, 0x05, 0x01]);
    let mut es = Vec::new();
    for nal in [a, b] {
        es.extend_from_slice(&(nal.len() as u16).to_be_bytes());
        es.extend_from_slice(nal);
    }
    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.set_video_codec(0, titles::Codec::H264).unwrap();
        // avcC header only: lengthSizeMinusOne = 1, no SPS/PPS.
        mux.set_codec_private(0, vec![1, 0x42, 0xC0, 0x1E, 0xFD, 0xE0, 0])
            .unwrap();
        mux.write_frame(0, 0, true, &es).unwrap();
    });
    let out = reassemble_es(&packets, VIDEO_PID);
    let mut want = vec![0, 0, 0, 1, 0x09, 0xF0, 0, 0, 0, 1];
    want.extend_from_slice(a);
    want.extend_from_slice(&[0, 0, 0, 1]);
    want.extend_from_slice(b);
    assert_eq!(out, want);
}

// The default (`video_codec` = HEVC) still converts: the pass-through above pins the flag.
#[test]
fn nal_video_es_is_converted_to_annex_b_by_default() {
    let es: Vec<u8> = vec![0x00, 0x00, 0x00, 0x06, 0xB3, 0x12, 0x34, 0x56, 0x78, 0x9A];

    let packets = muxed(&[VIDEO_PID], |mux| {
        // No set_video_codec call — the default must be the converting path.
        mux.write_frame(0, 0, true, &es).unwrap();
    });
    let out = reassemble_es(&packets, VIDEO_PID);
    assert_eq!(&out[..7], &[0, 0, 0, 1, 0x46, 0x02, 0x50], "the delimiter");
    assert_eq!(
        &out[7..11],
        &[0x00, 0x00, 0x00, 0x01],
        "the default path replaces the length prefix with an Annex-B start code"
    );
    assert_eq!(
        &out[11..17],
        &es[4..10],
        "the NAL body itself is carried unchanged"
    );
}

// PSI repeats per 100 ms of PTS progress, not per frame whose PTS strays from the last
// PSI (interleaved tracks, decode-order jitter); a large backward jump re-sends at once.
#[test]
fn pat_repeats_per_100ms_of_pts_progress() {
    let packets = muxed(&[AUDIO_PID, AUDIO_PID + 1], |mux| {
        mux.set_program(vec![0x81, 0x81]);
        // Two tracks 500 ms apart, 10 ms frames: PSI at 0 and 0.5..=1.4 s, not ~200.
        for n in 0..100i64 {
            mux.write_frame(0, n * 10_000_000, true, &[0x0B, 0x77])
                .unwrap();
            mux.write_frame(1, 500_000_000 + n * 10_000_000, true, &[0x0B, 0x77])
                .unwrap();
        }
        // 20 s is progress; back to 1.5 s is a discontinuity (> 10 s below the high).
        for pts in [20_000_000_000, 1_500_000_000] {
            mux.write_frame(0, pts, true, &[0x0B, 0x77]).unwrap();
        }
    });
    let pats = packets.iter().filter(|p| p.pid == 0).count();
    assert_eq!(pats, 13);
}

// The PES stream_id follows the declared stream_type: the MPEG audio types (13818-1
// Table 2-22) take an audio id, everything else private_stream_1.
#[test]
fn mpeg_audio_stream_types_get_an_audio_stream_id() {
    let types = [0x03u8, 0x04, 0x0F, 0x81, 0x06];
    let pids: Vec<u16> = (0..types.len() as u16).map(|k| AUDIO_PID + k).collect();
    let packets = muxed(&pids, |mux| {
        mux.set_program(types.to_vec());
        for t in 0..types.len() {
            mux.write_frame(t, 0, true, &[0xFF, 0xF1, 0x4C, 0x80])
                .unwrap();
        }
    });
    let ids: Vec<u8> = pids
        .iter()
        .map(|&pid| {
            let first = packets.iter().find(|p| p.pid == pid && p.pusi).unwrap();
            assert_eq!(first.payload[..3], [0, 0, 1]);
            first.payload[3]
        })
        .collect();
    assert_eq!(ids, [0xC0, 0xC0, 0xC0, 0xBD, 0xBD]);
}

// The PCR of an adaptation field (13818-1 §2.4.3.5): base * 300 + extension, 27 MHz.
fn af_pcr(af: &[u8]) -> Option<u64> {
    (af.len() >= 7 && af[0] & 0x10 != 0).then(|| {
        let base = (u64::from(u32::from_be_bytes([af[1], af[2], af[3], af[4]])) << 1)
            | u64::from(af[5] >> 7);
        base * 300 + (u64::from(af[5] & 1) << 8 | u64::from(af[6]))
    })
}

// 13818-1 §2.4.3.5 / BD-ROM: a PCR on the PMT's PCR_PID at most 100 ms apart, before
// the first PES; arrival stamps on the same 27 MHz clock, never past a PES's DTS nor
// more than the 1 s T-STD delay (§2.4.2.6) ahead of it.
#[test]
fn pcr_paces_arrival_at_most_100ms_apart_and_never_past_a_dts() {
    let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
        mux.set_program(vec![0x24, 0x81]);
        // 25 fps video + audio; frame 10 is a 2 MB keyframe (> 100 ms of packets),
        // then a 400 ms gap from frame 30.
        for i in 0..40i64 {
            let pts = i * 40_000_000 + if i >= 30 { 400_000_000 } else { 0 };
            let size = if i == 10 { 2_000_000 } else { 3_000 };
            let nal = fake_hevc_nal(if i % 10 == 0 { 19 } else { 1 }, size);
            mux.write_frame(0, pts, i % 10 == 0, &nal).unwrap();
            mux.write_frame(1, pts + 5_000_000, true, &[0x0B, 0x77, 0, 0])
                .unwrap();
        }
    });
    let pmt = packets.iter().find(|p| p.pid == PMT_PID).unwrap();
    assert_eq!(
        u16::from_be_bytes([pmt.payload[9], pmt.payload[10]]) & 0x1FFF,
        PCR_PID
    );
    let (mut last_ats, mut last_pcr, mut pes) = (0, None::<u64>, 0);
    for p in &packets {
        assert!(p.ats >= last_ats, "arrival stamps are monotonic");
        last_ats = p.ats;
        if p.pid == PCR_PID {
            let pcr = af_pcr(p.af.as_deref().unwrap()).unwrap();
            assert_eq!(pcr as u32 & 0x3FFF_FFFF, p.ats, "ATS on the PCR clock");
            if let Some(last) = last_pcr {
                assert!(pcr > last && pcr - last <= 2_700_000, "PCR {last} -> {pcr}");
            }
            last_pcr = Some(pcr);
        } else if p.pusi && p.pid != PMT_PID && p.pid != 0 {
            assert!(last_pcr.is_some(), "a PCR precedes the first PES");
            let dts = decode_time(&p.payload) * 300;
            let ats = u64::from(p.ats);
            assert!(
                ats <= dts && dts - ats <= 27_000_000,
                "ATS {ats} vs DTS {dts}"
            );
            pes += 1;
        }
    }
    assert_eq!(pes, 80);
}

// A timeline jump back past the reset window restarts the clock, flagged by the
// discontinuity_indicator (13818-1 §2.4.3.5), instead of stamping every later PES late.
#[test]
fn a_backward_timeline_jump_restarts_the_pcr_with_a_discontinuity() {
    let packets = muxed(&[AUDIO_PID], |mux| {
        mux.set_program(vec![0x81]);
        for pts in [
            0,
            5_000_000_000,
            10_000_000_000,
            15_000_000_000,
            1_000_000_000,
        ] {
            mux.write_frame(0, pts, true, &[0x0B, 0x77]).unwrap();
        }
    });
    let pcrs: Vec<(u64, bool)> = packets
        .iter()
        .filter(|p| p.pid == PCR_PID)
        .map(|p| {
            let af = p.af.as_deref().unwrap();
            (af_pcr(af).unwrap(), af[0] & 0x80 != 0)
        })
        .collect();
    let (last, flagged) = pcrs[pcrs.len() - 1];
    assert!(flagged && last < pcrs[pcrs.len() - 2].0, "{pcrs:?}");
    assert!(pcrs[..pcrs.len() - 1].iter().all(|&(_, d)| !d));
}

#[test]
fn audio_es_round_trips_byte_for_byte_through_demuxer() {
    // The mux→demux round trip must preserve every audio ES byte. A
    // muxer that dropped/duplicated payload on a packet boundary would
    // silently corrupt the audio. Use a payload spanning many packets.
    let es: Vec<u8> = (0..1000u32).map(|i| (i & 0xFF) as u8).collect();
    let packets = muxed(&[AUDIO_PID], |mux| {
        mux.write_frame(0, 0, false, &es).unwrap();
    });
    let got = reassemble_es(&packets, AUDIO_PID);
    assert_eq!(got, es, "audio ES must survive mux→demux unchanged");
    let pusi = packets.iter().find(|p| p.pusi).unwrap();
    // PES_packet_length: 3 optional-header bytes, 5 PTS bytes and the ES, big-endian.
    let len = u16::from_be_bytes([pusi.payload[4], pusi.payload[5]]);
    assert_eq!(usize::from(len), es.len() + 8);
}

#[test]
fn continuity_counter_wraps_modulo_16() {
    // ISO 13818-1: continuity_counter is 4 bits, incrementing per packet
    // on a PID and wrapping 15→0. A frame spanning >16 packets exercises
    // the wrap.
    let es: Vec<u8> = vec![0xAB; 20 * 184]; // 20 packets of audio payload
    let packets = muxed(&[AUDIO_PID], |mux| {
        mux.write_frame(0, 0, false, &es).unwrap();
    });
    let ccs: Vec<u8> = packets
        .iter()
        .filter(|p| p.pid == AUDIO_PID)
        .map(|p| p.cc)
        .collect();
    assert!(ccs.len() > 16, "need >16 packets to test the wrap");
    for w in ccs.windows(2) {
        assert_eq!(w[1], (w[0] + 1) & 0x0F, "CC increments mod 16");
    }
    // Prove a wrap actually occurred (a 15→0 transition exists).
    assert!(
        ccs.windows(2).any(|w| w[0] == 0x0F && w[1] == 0x00),
        "CC must wrap 15→0 across >16 packets"
    );
}

#[test]
fn negative_relative_pts_saturates_to_zero() {
    // A frame earlier than the origin (negative relative PTS) must encode PTS 0, not
    // an underflowed huge value. Video keyframe at t=2s seeds the origin at t=1s; a
    // later audio frame at t=0 is 1s BEFORE it, which must floor to 0.
    let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
        let idr = fake_hevc_nal(19, 50);
        mux.write_frame(0, 2_000_000_000, true, &idr).unwrap();
        // Audio a full 2s before the origin — must saturate, not wrap.
        mux.write_frame(1, 0, false, &[0x0B, 0x77, 0x00, 0x00])
            .unwrap();
    });
    assert_eq!(
        first_pts_90k(&packets, AUDIO_PID),
        0,
        "audio before the origin saturates to 0"
    );
}

// ISO/IEC 13818-1 §2.4.3.7: only the first PES of a split access unit may carry a PTS;
// repeating it on continuations makes each look like an independent AU at the same
// timestamp.
#[test]
fn split_access_unit_carries_pts_only_on_the_first_pes() {
    // Three PES worth of ES so there are two continuations to check.
    let big: Vec<u8> = (0..(2 * MAX_BD_PES_PAYLOAD + 3000))
        .map(|i| (i & 0xFF) as u8)
        .collect();
    let packets = muxed(&[AUDIO_PID], |mux| {
        mux.write_frame(0, 1_000_000_000, false, &big).unwrap();
    });
    let bounded = packets
        .iter()
        .filter(|p| p.pusi)
        .all(|p| p.payload[4..6] != [0, 0]);
    assert!(bounded, "every 0xBD PES must carry a bounded length");
    let flags = pes_pts_flags(&packets, AUDIO_PID);
    assert_eq!(flags.len(), 3, "the AU must split into three PES packets");
    assert_eq!(
        flags,
        vec![0b10, 0b00, 0b00],
        "only the PES containing the first byte of the access unit may carry a PTS"
    );
    // And the split is still lossless with the shorter continuation headers.
    assert_eq!(
        reassemble_es(&packets, AUDIO_PID),
        big,
        "split audio still reassembles byte-for-byte"
    );
}

// A private_stream_1 frame of exactly the limit fills one PES to PES_packet_length
// 0xFFFF; one byte more splits into two.
#[test]
fn bd_audio_split_boundary_is_exact() {
    for (len, pes) in [(65_527usize, 1usize), (65_528, 2)] {
        let mut sink: Vec<u8> = Vec::new();
        {
            let mut mux = TsMuxer::new(&mut sink, &[AUDIO_PID]);
            mux.write_frame(0, 0, false, &vec![0x5A; len]).unwrap();
            mux.finish().unwrap();
        }
        let packets = parse_bd_ts(&sink);
        let starts: Vec<&TsPacket> = packets.iter().filter(|p| p.pusi).collect();
        assert_eq!(starts.len(), pes, "{len} bytes");
        let first = u16::from_be_bytes([starts[0].payload[4], starts[0].payload[5]]);
        assert_eq!(first, 0xFFFF, "{len} bytes: the first PES is full");
        assert_eq!(reassemble_es(&packets, AUDIO_PID), vec![0x5A; len]);
    }
}

// An oversized video access unit must stay ONE PES (unbounded-length
// form), never split like bounded private_stream_1 audio/subtitle data —
// a split here would emit multiple independent-looking video AUs.
#[test]
fn oversized_video_frame_is_one_pes_not_split() {
    let big = fake_hevc_nal(19, MAX_BD_PES_PAYLOAD + 5000);
    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.write_frame(0, 0, true, &big).unwrap();
    });
    let pusi_count = packets
        .iter()
        .filter(|p| p.pid == VIDEO_PID && p.pusi)
        .count();
    assert_eq!(
        pusi_count, 1,
        "an oversized video access unit must still be exactly one PES \
             (one PUSI packet), using the unbounded length form, not split \
             into several PES the way bounded private_stream_1 data is"
    );
    let first = packets.iter().find(|p| p.pid == VIDEO_PID && p.pusi);
    let first = &first.expect("one PES").payload;
    assert_eq!(first[3], 0xE0, "video stream_id");
    assert_eq!(
        first[4..6],
        [0, 0],
        "video PES length is the unbounded 0 form"
    );
}

// The RAI first packet of a keyframe video PES needs only the MINIMUM
// adaptation field (2 bytes).
#[test]
fn rai_adaptation_field_uses_the_minimum_two_bytes() {
    let packets = muxed(&[VIDEO_PID], |mux| {
        // Comfortably larger than one TS payload so the first packet is
        // entirely full: AF(2) + payload(182) = 184.
        let idr = fake_hevc_nal(19, 1000);
        mux.write_frame(0, 0, true, &idr).unwrap();
    });
    let first_pusi = packets
        .iter()
        .find(|p| p.pid == VIDEO_PID && p.pusi)
        .expect("video PUSI packet exists");
    let af = first_pusi.af.as_ref().expect("AF present on keyframe PES");
    assert_eq!(af.first(), Some(&0x40), "RAI bit set");
    assert_eq!(
        af.len(),
        1,
        "AF body (length byte stripped) must be exactly [flags] = 1 byte \
             (2 total with the length byte) when there is enough data to fill \
             the rest of the packet as payload"
    );
    assert_eq!(first_pusi.payload.len(), 182);
}

// The PTS top byte carries bits 29..32: only a PTS large enough to set them proves them.
#[test]
fn pts_high_bits_survive_encoding() {
    // pts_ns is an exact multiple of 100_000 so the ns->90kHz conversion is exact;
    // N * 9 lands just above 2^31, setting bit 31 of the 33-bit PTS field.
    const N: u64 = 238_609_295;
    let big_pts_ticks: u64 = N * 9;
    let big_pts_ns = (N * 100_000) as i64;
    let packets = muxed(&[VIDEO_PID], |mux| {
        let idr = fake_hevc_nal(19, 50);
        mux.write_frame(0, 0, true, &idr).unwrap(); // base = 0
        let p = fake_hevc_nal(1, 50);
        mux.write_frame(0, big_pts_ns, false, &p).unwrap();
    });
    assert_eq!(
        all_pts_90k(&packets, VIDEO_PID),
        [H, H + big_pts_ticks],
        "the high bits (29..32) of a large PTS must round-trip through encoding"
    );
}

// ════════════════════════════════════════════════════════════════════
// S0a goldens (design §7 "m2ts goldens", MPG3-1, MPG4-3)
// ════════════════════════════════════════════════════════════════════

use packetizer::codec::pts_to_ns;
use packetizer::decode_ts::test_es::{self as es, H264Sps};

/// FNV-1a 64: a stable digest for recorded golden output.
fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ b as u64).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Every PES on `pid` in order, with the TS packets it took.
fn pes_by_pid(packets: &[TsPacket], pid: u16) -> Vec<(Vec<u8>, usize)> {
    let mut out: Vec<(Vec<u8>, usize)> = Vec::new();
    for p in packets.iter().filter(|p| p.pid == pid) {
        if p.pusi || out.is_empty() {
            out.push((Vec::new(), 0));
        }
        let last = out.last_mut().expect("pushed above");
        last.0.extend_from_slice(&p.payload);
        last.1 += 1;
    }
    out
}

/// Raw 192-byte packets of `pid`, concatenated.
fn pid_bytes(buf: &[u8], pid: u16) -> Vec<u8> {
    buf.chunks(BD_SOURCE_PACKET_BYTES)
        .filter(|c| ((((c[5] & 0x1F) as u16) << 8) | c[6] as u16) == pid)
        .flatten()
        .copied()
        .collect()
}

// Tick sources (MPG4-3): the seeding audio has p ≡ 0 (mod 9); video steps by 3754 ≡ 1,
// so its residues cycle and B pictures land on p mod 9 ∈ {1..4} as well as 5..8.
const AUDIO_TICK0: i64 = 897_120;
const AUDIO_STEP: i64 = 2_880;
const VIDEO_TICK0: i64 = 900_001;
const VIDEO_STEP: i64 = 3_754;

/// (track, pts_ns, keyframe, data) in arrival order: an audio frame first, optionally a
/// non-key video frame (dropped at arrival), then video (decode order) + audio.
fn golden_frames(
    sps: &H264Sps,
    decode: &[(i64, bool)],
    lead_non_key: bool,
) -> Vec<(usize, i64, bool, Vec<u8>)> {
    let audio = |j: i64| {
        (
            1,
            pts_to_ns(AUDIO_TICK0 + j * AUDIO_STEP),
            false,
            vec![0x0B, 0x77, j as u8, 0x5A],
        )
    };
    let mut out = vec![audio(0)];
    if lead_non_key {
        let p = es::length_prefixed(&[es::h264_slice(sps, false, 0, 7, None)]);
        out.push((0, pts_to_ns(VIDEO_TICK0 + 40 * VIDEO_STEP), false, p));
    }
    for (i, &(d, idr)) in decode.iter().enumerate() {
        let mut nals = Vec::new();
        if idr {
            nals.push(sps.nal()); // in-band SPS re-assert, as the H.264 parser emits
        }
        let mut slice = es::h264_slice(sps, idr, 0, i as u32 % 16, None);
        slice.extend(std::iter::repeat_n(
            0x5C,
            300 + 37 * i + if i == 6 { 2 } else { 0 },
        ));
        nals.push(slice);
        let pts = pts_to_ns(VIDEO_TICK0 + d * VIDEO_STEP);
        out.push((0, pts, idr, es::length_prefixed(&nals)));
        out.push(audio(i as i64 + 1));
    }
    out
}

fn mux_golden(sps: &H264Sps, frames: &[(usize, i64, bool, Vec<u8>)]) -> Vec<u8> {
    let mut sink = Vec::new();
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID, AUDIO_PID]);
        mux.omit_aud = true;
        mux.set_video_codec(0, Codec::H264).unwrap();
        mux.set_codec_private(0, es::avcc(&sps.nal())).unwrap();
        for (t, pts, key, data) in frames {
            mux.write_frame(*t, *pts, *key, data).unwrap();
        }
        mux.finish().unwrap();
    }
    sink
}

/// Golden A: audio + non-reordered H.264 (`max_num_reorder_frames = 0`).
fn golden_a() -> Vec<u8> {
    let sps = es::sps_with_reorder(0);
    let decode: Vec<_> = (0..12).map(|d| (d, d % 6 == 0)).collect();
    mux_golden(&sps, &golden_frames(&sps, &decode, false))
}

/// Golden B: reordered H.264 B-pyramid (R = 2), two GOPs, audio first, the first
/// arriving video frame non-key.
fn golden_b() -> Vec<u8> {
    let sps = es::sps_with_reorder(2);
    let gop = [0, 4, 2, 1, 3, 8, 6, 5, 7];
    let decode: Vec<_> = gop
        .iter()
        .map(|&d| (d, d == 0))
        .chain(gop.iter().map(|&d| (9 + d, d == 0)))
        .collect();
    mux_golden(&sps, &golden_frames(&sps, &decode, true))
}

/// Golden C: SPS-less fake HEVC (no parameter set, so R = 0) with reordered PTS + audio.
fn golden_c() -> Vec<u8> {
    let mut sink = Vec::new();
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID, AUDIO_PID]);
        mux.omit_aud = true;
        for (i, d) in [0i64, 3, 1, 2, 6, 4, 5].into_iter().enumerate() {
            let nal = fake_hevc_nal(if i == 0 { 19 } else { 1 }, 200 + i);
            mux.write_frame(0, pts_to_ns(VIDEO_TICK0 + d * VIDEO_STEP), i == 0, &nal)
                .unwrap();
            let a = pts_to_ns(AUDIO_TICK0 + i as i64 * AUDIO_STEP);
            mux.write_frame(1, a, false, &[0x0B, 0x77, i as u8])
                .unwrap();
        }
        mux.finish().unwrap();
    }
    sink
}

// Digests of the pre-S0a writer's output (origin/dev bbcce1d); S0b's PTS delta is
// undone before comparing (`as_s0a`, `s0a_tick`).
const GOLDEN_A: u64 = 0xe76c_c4fa_bd69_9166;
const GOLDEN_B_AUDIO: u64 = 0x2f58_2a68_48d5_835c;
const GOLDEN_B_PES_ORDER: u64 = 0x01d8_5336_c980_c698;
const GOLDEN_C: u64 = 0xbce9_708f_32b8_f90b;
const GOLDEN_B_VIDEO: [(u64, usize); 18] = [
    (0xce39_af4d_07da_4e8c, 3),
    (0xdd2c_1dfe_972e_49c4, 2),
    (0x0743_afab_5034_0970, 3),
    (0x378d_5374_ca8e_1948, 3),
    (0x3f4b_f881_2144_fa3d, 3),
    (0x0875_ae46_1852_8cea, 3),
    (0x96f2_8d3d_d738_397f, 3),
    (0x21f1_01a2_c5bb_92d6, 4),
    (0x34a8_aa4b_6083_01d4, 4),
    (0x7214_a185_1443_8afc, 4),
    (0x8313_dbb1_4f96_3e95, 4),
    (0xa95a_516e_c7a1_c243, 4),
    (0x72b0_649e_66e3_901d, 5),
    (0xa15c_2a41_135c_2d58, 5),
    (0x837a_e12e_74b7_ed33, 5),
    (0xbdba_c585_9e07_aca2, 5),
    (0x1df9_bc86_22fd_64fd, 5),
    (0x806d_6835_3776_7346, 6),
];

/// h222:6425-6429 (§2.7.5), verbatim.
const SPEC_DTS_IFF: &str = "A decoding_timestamp (DTS) shall appear in a PES packet header \
if and only if the following two conditions are met: • a PTS is present in the PES packet \
header; • the decoding time differs from the presentation time.";

/// h222:3236-3238 (§2.4.3.7), verbatim.
const SPEC_PTS_DTS_FLAGS: &str = "When the PTS_DTS_flags field is set to '10', the PTS \
fields shall be present in the PES packet header. When the PTS_DTS_flags field is set to '11', \
both the PTS fields and DTS fields shall be present in the PES packet header.";

fn ts33(b: &[u8]) -> u64 {
    ((((b[0] >> 1) & 0x07) as u64) << 30)
        | ((b[1] as u64) << 22)
        | (((b[2] >> 1) as u64) << 15)
        | ((b[3] as u64) << 7)
        | ((b[4] >> 1) as u64)
}

/// (PTS, DTS) of a PES header; DTS `None` unless PTS_DTS_flags = '11'.
fn pes_times(pes: &[u8]) -> (u64, Option<u64>) {
    let flags = pes[7] >> 6;
    let pts = ts33(&pes[9..14]);
    (pts, (flags == 0b11).then(|| ts33(&pes[14..19])))
}

/// When a PES is decoded: its DTS, or its PTS when it has none.
fn decode_time(pes: &[u8]) -> u64 {
    let (pts, dts) = pes_times(pes);
    dts.unwrap_or(pts)
}

/// The PES as the pre-S0a writer emitted it: DTS removed, flags '10', length 5.
fn strip_dts(pes: &[u8]) -> Vec<u8> {
    let mut out = pes[..6].to_vec();
    out.extend_from_slice(&[0x80, 0x80, 5, (pes[9] & 0x0F) | 0x20]);
    out.extend_from_slice(&pes[10..14]);
    out.extend_from_slice(&pes[19..]);
    out
}

// Per spec (§2.7.5); do not change without a spec citation proving otherwise.
#[test]
fn golden_non_reordered_h264_output_is_pre_s0a_plus_the_s0b_tick_delta() {
    let decode: Vec<i64> = (0..12).collect();
    let (s0a, moved) = as_s0a(&golden_a(), &decode, 13, AUDIO_TICK0);
    assert_eq!(
        fnv(&s0a),
        GOLDEN_A,
        "R = 0: PTS only, byte-identical up to the S0b delta"
    );
    // Seed residue 0: exactly the video ticks with p mod 9 ∈ {1..4} moved (J16).
    assert_eq!(
        moved, 7,
        "7 of 12 video PTS move +1 tick; audio (residue 0) none"
    );
}

#[test]
fn golden_sps_less_fake_hevc_output_is_pre_s0a_plus_the_s0b_tick_delta() {
    let (s0a, moved) = as_s0a(&golden_c(), &[0, 3, 1, 2, 6, 4, 5], 7, VIDEO_TICK0);
    assert_eq!(
        fnv(&s0a),
        GOLDEN_C,
        "no parameter set: R = 0, no hold (MPG4-4)"
    );
    // Seed residue 1: a tick moves iff its residue is 2..4 (displays 1..3).
    assert_eq!(
        moved, 3,
        "3 of 7 video PTS move +1 tick; audio (residue 0) none"
    );
}

/// The tick S0a wrote for source tick `p` (its ns-domain origin, then floor), with
/// the origin seeded by source tick `seed`.
fn s0a_tick(p: i64, seed: i64) -> u64 {
    let base = pts_to_ns(seed) - ORIGIN_HEADROOM_NS;
    (pts_to_ns(p) - base) as u64 * 9 / 100_000
}

/// Overwrite a PES header's PTS, keeping its prefix nibble.
fn set_pts(pes: &mut [u8], pts: u64) {
    let mut v = Vec::new();
    crate::mpg::pack::push_timestamp(&mut v, pes[9] >> 4, pts);
    pes[9..14].copy_from_slice(&v);
}

/// Undo the S0b delta on a PTS-only output: each PES PTS back to what S0a wrote (video by
/// `video_display` index, audio frame j at `AUDIO_TICK0 + j·AUDIO_STEP`, `seed` seeding).
/// Returns the bytes and the count of moved PTS.
fn as_s0a(buf: &[u8], video_display: &[i64], audio: i64, seed: i64) -> (Vec<u8>, usize) {
    let mut out = buf.to_vec();
    let (mut v, mut a, mut moved) = (0, 0, 0);
    for pkt in out.chunks_mut(BD_SOURCE_PACKET_BYTES) {
        if pkt[5] & 0x40 == 0 {
            continue;
        }
        let pid = (((pkt[5] & 0x1F) as u16) << 8) | pkt[6] as u16;
        let src = if pid == VIDEO_PID {
            v += 1;
            VIDEO_TICK0 + video_display[v - 1] * VIDEO_STEP
        } else {
            a += 1;
            AUDIO_TICK0 + (a - 1) * AUDIO_STEP
        };
        let at = 8 + if pkt[7] & 0x20 != 0 {
            1 + pkt[8] as usize
        } else {
            0
        };
        let pes = &mut pkt[at..];
        assert_eq!(pes[7] >> 6, 0b10, "PTS only");
        assert_eq!(
            ts33(&pes[9..14]),
            (src - seed + 90_000) as u64,
            "source tick"
        );
        moved += (ts33(&pes[9..14]) != s0a_tick(src, seed)) as usize;
        set_pts(pes, s0a_tick(src, seed));
    }
    assert_eq!((v, a), (video_display.len(), audio));
    (out, moved)
}

// Per spec (§2.7.5); do not change without a spec citation proving otherwise.
#[test]
fn golden_reordered_h264_changes_only_the_dts_bearing_video_pes() {
    let b = golden_b();
    let packets = parse_bd_ts(&b);
    assert_eq!(
        fnv(&pid_bytes(&b, AUDIO_PID)),
        GOLDEN_B_AUDIO,
        "audio PID byte-identical: origin, drop decisions and CC unchanged"
    );
    assert_eq!(
        fnv(&pes_order(&packets)),
        GOLDEN_B_PES_ORDER,
        "PES interleave unchanged"
    );
    let video = pes_by_pid(&packets, VIDEO_PID);
    assert_eq!(
        video.len(),
        GOLDEN_B_VIDEO.len(),
        "the non-key lead frame is still dropped"
    );
    let (mut with_dts, mut extra) = (Vec::new(), 0);
    for (i, ((pes, n), (want, n0))) in video.iter().zip(GOLDEN_B_VIDEO).enumerate() {
        let (pts, dts) = pes_times(pes);
        let pre = match dts {
            Some(dts) => {
                assert!(dts < pts, "{SPEC_DTS_IFF}: PES {i} DTS {dts} vs PTS {pts}");
                with_dts.push(i);
                strip_dts(pes)
            }
            None => pes.clone(),
        };
        // S0b (J16): the PTS is the source tick; S0a wrote its floor.
        let mut pre = pre;
        let src = VIDEO_TICK0 + GOLDEN_B_DISPLAY[i] * VIDEO_STEP;
        assert_eq!(
            pts,
            (src - AUDIO_TICK0 + 90_000) as u64,
            "PES {i}: source tick"
        );
        set_pts(&mut pre, s0a_tick(src, AUDIO_TICK0));
        assert_eq!(
            fnv(&pre),
            want,
            "PES {i} identical to pre-S0a apart from DTS and delta"
        );
        assert!(
            *n == n0 || *n == n0 + 1,
            "PES {i}: +5 header bytes add at most one packet"
        );
        extra += n - n0;
    }
    // b1, b5, b10, b14 are presented as decoded (DTS = PTS, h222:2010-2012): PTS only.
    let pts_only = [3, 7, 12, 16];
    assert_eq!(
        with_dts,
        (0..18)
            .filter(|i| !pts_only.contains(i))
            .collect::<Vec<_>>()
    );
    // The video PID's continuity_counter shifts by this many packets after the first
    // DTS-bearing PES that grew (design §2.3 "What S0 changes" 2); CC stays contiguous.
    assert_eq!(extra, EXPECTED_VIDEO_CC_SHIFT);
    let ccs: Vec<u8> = packets
        .iter()
        .filter(|p| p.pid == VIDEO_PID)
        .map(|p| p.cc)
        .collect();
    assert!(ccs.windows(2).all(|w| w[1] == (w[0] + 1) & 0x0F));
}
const EXPECTED_VIDEO_CC_SHIFT: usize = 1;
// Golden B's video PES in output (decode) order, as display indices.
const GOLDEN_B_DISPLAY: [i64; 18] = [0, 4, 2, 1, 3, 8, 6, 5, 7, 9, 13, 11, 10, 12, 17, 15, 14, 16];

fn mpeg2_es(first: bool, coding: u8, structure: u8, low_delay: bool) -> Vec<u8> {
    let mut v = if first {
        es::mpeg2_seq(3, low_delay)
    } else {
        Vec::new()
    };
    v.extend(es::mpeg2_pic(coding, structure));
    v
}

/// MPEG-2 frame pictures on `pid` (decode order, display index × 1/24 s from 1 s).
fn mux_mpeg2(pid: u16, order: &[(i64, u8)], low_delay: bool) -> Vec<(u64, Option<u64>)> {
    let packets = muxed(&[pid], |mux| {
        mux.set_video_codec(0, Codec::Mpeg2).unwrap();
        for (i, &(d, t)) in order.iter().enumerate() {
            let data = mpeg2_es(i == 0, t, 3, low_delay);
            mux.write_frame(0, 1_000_000_000 + d * 41_666_667, t == 1, &data)
                .unwrap();
        }
    });
    pes_by_pid(&packets, pid)
        .iter()
        .map(|(p, _)| pes_times(p))
        .collect()
}

const IBBP: [(i64, u8); 7] = [(0, 1), (3, 2), (1, 3), (2, 3), (6, 2), (4, 3), (5, 3)];

// Per spec (§2.7.5, h222:3236-3238); do not change without a spec citation proving otherwise.
#[test]
fn mpeg2_ibbp_i_and_p_carry_dts_b_carry_pts_only() {
    let t = mux_mpeg2(VIDEO_PID, &IBBP, false);
    let flags: Vec<bool> = t.iter().map(|(_, d)| d.is_some()).collect();
    assert_eq!(
        flags,
        [true, true, false, false, true, false, false],
        "{SPEC_PTS_DTS_FLAGS}"
    );
    let written: Vec<u64> = t.iter().filter_map(|(_, d)| *d).collect();
    assert!(
        written.windows(2).all(|w| w[0] < w[1]),
        "DTS strictly increase"
    );
    assert!(
        t.iter().all(|(p, d)| d.is_none_or(|d| d < *p)),
        "{SPEC_DTS_IFF}"
    );
    // P3 decodes when I0 is presented (h222:3290-3291).
    assert_eq!(t[1].1, Some(t[0].0));
}

// Per spec (design §0 S0 scope, MPG4-8); do not change without a spec citation.
#[test]
fn dts_only_on_video_pids_0x1011_to_0x101f() {
    for pid in [0x00E0, 0xFD55, 0x1100] {
        let t = mux_mpeg2(pid, &IBBP, false);
        assert!(
            t.iter().all(|(_, d)| d.is_none()),
            "PID {pid:#x} stays PTS-only (F6/F7)"
        );
    }
    for pid in [0x1011, 0x101F] {
        assert!(
            mux_mpeg2(pid, &IBBP, false)
                .iter()
                .any(|(_, d)| d.is_some())
        );
    }
}

#[test]
fn low_delay_mpeg2_on_a_video_pid_stays_pts_only() {
    let t = mux_mpeg2(VIDEO_PID, &[(0, 1), (1, 2), (2, 2)], true);
    assert!(t.iter().all(|(_, d)| d.is_none()));
}

#[test]
fn short_input_with_at_most_r_units_is_written_not_mux_empty() {
    let sps = es::sps_with_reorder(2);
    let mut sink = Vec::new();
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
        mux.set_video_codec(0, Codec::H264).unwrap();
        mux.set_codec_private(0, es::avcc(&sps.nal())).unwrap();
        let f = |idr, n| es::length_prefixed(&[es::h264_slice(&sps, idr, 0, n, None)]);
        mux.write_frame(0, 0, true, &f(true, 0)).unwrap();
        mux.write_frame(0, 166_666_667, false, &f(false, 1))
            .unwrap();
        mux.finish()
            .expect("held units are drained before the check for an empty output");
    }
    let t: Vec<_> = pes_by_pid(&parse_bd_ts(&sink), VIDEO_PID)
        .iter()
        .map(|(p, _)| pes_times(p))
        .collect();
    assert_eq!(t.len(), 2);
    assert_eq!(
        t[1].1,
        Some(t[0].0),
        "EOF start-up over 2 units: DTS_1 = S[0]"
    );
    assert!(t[0].1.is_some_and(|d| d < t[0].0));
}

#[test]
fn slideshow_hold_cap_release_counts_and_never_duplicates_a_dts() {
    // MPEG-2 R = 1, I0 at 0 s, audio every 100 ms, P1 at 5 s (MPG4-1b).
    let mut sink = Vec::new();
    let counters;
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID, AUDIO_PID]);
        mux.set_video_codec(0, Codec::Mpeg2).unwrap();
        mux.write_frame(0, 0, true, &mpeg2_es(true, 1, 3, false))
            .unwrap();
        for j in 0..50 {
            mux.write_frame(1, j * 100_000_000, false, &[0x0B, 0x77, j as u8])
                .unwrap();
        }
        mux.write_frame(0, 5_000_000_000, false, &mpeg2_es(false, 2, 3, false))
            .unwrap();
        mux.finish().unwrap();
        counters = mux.dts_counters();
    }
    let packets = parse_bd_ts(&sink);
    let t: Vec<_> = pes_by_pid(&packets, VIDEO_PID)
        .iter()
        .map(|(p, _)| pes_times(p))
        .collect();
    assert_eq!(t[0].1, None, "one held unit: DTS = S[0] = PTS");
    assert_eq!(t[1].1, Some(t[0].0 + 1), "DTS_last + 1, not a duplicate");
    assert_eq!(counters.hold_overflow, 1, "dts_hold_overflow");
    assert_eq!(counters.order_violations, 1, "dts_order_violations");
    assert_eq!(
        all_pts_90k(&packets, AUDIO_PID).len(),
        50,
        "every held audio frame written"
    );
}

// A video-only slideshow (R = 1, I0 at 0 s, P1 at 5 s): the start-up T is the stated
// frame period, never the 5 s gap, so no DTS clamps below 0 and nothing is counted.
#[test]
fn video_only_slideshow_start_up_uses_the_frame_period_not_the_gap() {
    let mut sink = Vec::new();
    let counters;
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
        mux.set_video_codec(0, Codec::Mpeg2).unwrap();
        mux.write_frame(0, 0, true, &mpeg2_es(true, 1, 3, false))
            .unwrap();
        mux.write_frame(0, 5_000_000_000, false, &mpeg2_es(false, 2, 3, false))
            .unwrap();
        mux.finish().unwrap();
        counters = mux.dts_counters();
    }
    let t: Vec<_> = pes_by_pid(&parse_bd_ts(&sink), VIDEO_PID)
        .iter()
        .map(|(p, _)| pes_times(p))
        .collect();
    assert_eq!(
        counters,
        DtsCounters::default(),
        "no false dts_order_violations"
    );
    assert_eq!(
        t[0].1,
        Some(t[0].0 - 3_600),
        "DTS_0 = PTS_0 − one 25 Hz frame"
    );
    assert_eq!(t[1].1, Some(t[0].0), "P1 decodes when I0 is presented");
}

#[test]
fn hold_cap_by_bytes_releases_in_arrival_order() {
    let mut sink = Vec::new();
    let counters;
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID, AUDIO_PID]);
        mux.set_video_codec(0, Codec::Mpeg2).unwrap();
        mux.write_frame(0, 0, true, &mpeg2_es(true, 1, 3, false))
            .unwrap();
        let big = vec![0xA5u8; 64 * 1024 * 1024 + 1];
        mux.write_frame(1, 10_000_000, false, &big).unwrap();
        mux.write_frame(0, 41_666_667, false, &mpeg2_es(false, 2, 3, false))
            .unwrap();
        mux.finish().unwrap();
        counters = mux.dts_counters();
    }
    assert_eq!(counters.hold_overflow, 1, "64 MiB held: released");
    let order = pes_order(&parse_bd_ts(&sink));
    assert_eq!(
        &order[..4],
        &[0x10, 0x11, 0x11, 0x00],
        "video, then the big audio: arrival order"
    );
}

// Design §2.3 (MPG4-2): a negative absolute IR PTS pair keeps its offset.
#[test]
fn negative_pts_audio_video_pair_keeps_its_offset() {
    let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
        mux.write_frame(0, -40_000_000, true, &fake_hevc_nal(19, 50))
            .unwrap();
        mux.write_frame(1, -80_000_000, false, &[0x0B, 0x77, 0, 0])
            .unwrap();
    });
    let (v, a) = (
        first_pts_90k(&packets, VIDEO_PID),
        first_pts_90k(&packets, AUDIO_PID),
    );
    assert_eq!(
        (v, a),
        (H, H - 3_600),
        "−40 ms video, −80 ms audio: 40 ms apart"
    );
}

/// The PID of every PES start, in output order: the interleave of access units.
fn pes_order(packets: &[TsPacket]) -> Vec<u8> {
    packets
        .iter()
        .filter(|p| p.pusi)
        .flat_map(|p| p.pid.to_be_bytes())
        .collect()
}

#[test]
fn start_up_hold_and_pmt_limits_have_their_documented_values() {
    assert_eq!(HOLD_CAP_BYTES, 64 * 1024 * 1024);
    assert_eq!(HOLD_CAP_TICKS, 90_000);
    assert_eq!(HOLD_CAP_FRAMES, 65_536);
    assert_eq!(ORIGIN_HEADROOM_TICKS, 90_000);
    assert_eq!(
        MAX_PMT_ENTRIES, 200,
        "(1021 - 13 - 6) / 5 entries fit one section"
    );
    assert_eq!(
        PACKET_STC, 317,
        "one 188-byte packet at 128 Mb/s in 27 MHz ticks"
    );
}

#[test]
fn psi_repeats_exactly_when_100ms_of_pts_have_passed() {
    let pats = |second_ns: i64| {
        let mut sink: Vec<u8> = Vec::new();
        {
            let mut mux = TsMuxer::new(&mut sink, &[AUDIO_PID]);
            mux.set_program(vec![0x81]);
            mux.write_frame(0, 0, true, &[0x0B, 0x77]).unwrap();
            mux.write_frame(0, second_ns, true, &[0x0B, 0x77]).unwrap();
            mux.finish().unwrap();
        }
        parse_bd_ts(&sink).iter().filter(|p| p.pid == 0).count()
    };
    assert_eq!(pats(99_000_000), 1, "99 ms later is not due");
    assert_eq!(pats(100_000_000), 2, "exactly 9000 ticks later is due");
}

// The ES of each PES on `pid`, in order.
fn pes_payloads(packets: &[TsPacket], pid: u16) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    for p in packets.iter().filter(|p| p.pid == pid) {
        if p.pusi {
            out.push(p.payload[9 + p.payload[8] as usize..].to_vec());
        } else if let Some(last) = out.last_mut() {
            last.extend_from_slice(&p.payload);
        }
    }
    out
}

fn auds(es: &[u8]) -> usize {
    es.windows(5).filter(|w| *w == [0, 0, 0, 1, 0x09]).count()
}

#[test]
fn each_h264_access_unit_opens_with_a_delimiter() {
    let sps = es::sps_with_reorder(0);
    let idr = es::length_prefixed(&[es::h264_slice(&sps, true, 0, 0, None)]);
    let next = es::length_prefixed(&[es::h264_slice(&sps, false, 0, 1, None)]);
    let out = h264_frames(&[(true, &idr), (false, &next)]).0;
    assert_eq!(out.len(), 2);
    for pes in &out {
        assert_eq!(&pes[..6], &[0, 0, 0, 1, 0x09, 0xF0]);
    }
    assert_eq!(&out[0][6..10], &[0, 0, 0, 1]);
    assert_eq!(out[0][10] & 0x1F, 7, "the SPS follows the delimiter");
}

#[test]
fn a_source_delimiter_is_not_doubled() {
    let au = es::length_prefixed(&[vec![0x09, 0xF0], vec![0x65, 0x88, 0x84]]);
    let out = h264_frames(&[(true, &au)]).0;
    assert_eq!(auds(&out[0]), 1, "{:02X?}", out[0]);
}

#[test]
fn a_delimiter_ahead_of_a_truncated_slice_writes_nothing_of_it() {
    // A source delimiter, then a slice whose length prefix runs past the access unit.
    let mut au = es::length_prefixed(&[vec![0x09, 0xF0]]);
    au.extend_from_slice(&[0, 0, 0, 9, 0x65, 0x88]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let out = h264_frames(&[(true, &idr), (false, &au), (true, &au)]).0;
    // A keyframe without its slice is left out whole.
    assert_eq!(out.len(), 2);
    assert_eq!(out[1], [0, 0, 0, 1, 0x09, 0xF0]);
}

#[test]
fn a_field_pair_gets_a_delimiter_per_picture() {
    // Two slices with first_mb_in_slice 0: the two fields of one access unit.
    let au = es::length_prefixed(&[vec![0x41, 0x80, 0x11], vec![0x41, 0x80, 0x22]]);
    let out = h264_frames(&[(true, &au)]).0;
    assert_eq!(auds(&out[0]), 2, "{:02X?}", out[0]);
}

// Empty frames sharing one timestamp add no bytes and no time: the frame count caps them.
#[test]
fn the_start_up_hold_is_capped_by_frame_count() {
    let mut sink = Vec::new();
    let counters;
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID, AUDIO_PID]);
        mux.set_video_codec(0, Codec::Mpeg2).unwrap();
        mux.write_frame(0, 0, true, &mpeg2_es(true, 1, 3, false))
            .unwrap();
        for _ in 0..65_537 {
            mux.write_frame(1, 10_000_000, false, &[]).unwrap();
        }
        mux.finish().unwrap();
        counters = mux.dts_counters();
    }
    assert_eq!(counters.hold_overflow, 1, "65,536 frames held: released");
}

// Timestamps that proved damaged moved the clock and the PAT/PMT schedule ahead by less
// than the reset window: both come back with the next frame.
#[test]
fn a_clock_moved_by_damaged_timestamps_comes_back() {
    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.set_program(vec![0x24]);
        for i in 0..50i64 {
            if i == 24 {
                mux.forget_above(19 * 40_000_000);
            }
            let damage = if (20..24).contains(&i) {
                5_000_000_000
            } else {
                0
            };
            let nal = fake_hevc_nal(if i == 0 { 19 } else { 1 }, 3_000);
            mux.write_frame(0, i * 40_000_000 + damage, i == 0, &nal)
                .unwrap();
        }
    });
    let returned = packets
        .iter()
        .enumerate()
        .filter(|(_, p)| p.pusi && p.pid == VIDEO_PID)
        .nth(23)
        .map(|(i, _)| i + 1)
        .expect("24 video PES");
    let later = &packets[returned..];
    for p in later.iter().filter(|p| p.pusi && p.pid == VIDEO_PID) {
        let dts = decode_time(&p.payload) * 300;
        let ats = u64::from(p.ats);
        assert!(
            ats <= dts && dts - ats <= 27_000_000,
            "ATS {ats} vs DTS {dts}"
        );
    }
    let pcr = later.iter().find(|p| p.pid == PCR_PID).expect("a PCR");
    assert!(
        pcr.af.as_deref().unwrap()[0] & 0x80 != 0,
        "discontinuity_indicator"
    );
    let pats = later.iter().filter(|p| p.pid == 0).count();
    assert!(pats >= 8, "{pats} PATs after the return");
}

// A damaged access unit with no whole NAL writes nothing, not its raw bytes.
#[test]
fn a_video_unit_with_no_whole_nal_is_left_out() {
    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.write_frame(0, 0, true, &fake_hevc_nal(19, 50)).unwrap();
        mux.write_frame(0, 41_000_000, false, &[0xFF; 32]).unwrap();
        mux.write_frame(0, 82_000_000, false, &fake_hevc_nal(1, 50))
            .unwrap();
    });
    let pusi = packets.iter().filter(|p| p.pid == VIDEO_PID && p.pusi);
    assert_eq!(pusi.count(), 2);
    let bytes = reassemble_es(&packets, VIDEO_PID);
    assert!(
        !bytes.windows(8).any(|w| w == [0xFF; 8]),
        "raw bytes written"
    );
}

// A track that sends its own parameter sets is not given the record's ones again.
#[test]
fn a_track_with_sets_in_band_gets_no_repeat() {
    let marker: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];
    let mut hvcc = vec![0u8; 22];
    hvcc.extend_from_slice(&[1, 32, 0, 1, 0, marker.len() as u8]);
    hvcc.extend_from_slice(marker);
    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.set_codec_private(0, hvcc).unwrap();
        let idr = fake_hevc_nal(19, 50);
        let first = [fake_hevc_nal(33, 20), idr.clone()].concat();
        mux.write_frame(0, 0, true, &first).unwrap();
        mux.write_frame(0, 41_000_000, true, &idr).unwrap();
        mux.write_frame(0, 82_000_000, true, &idr).unwrap();
    });
    let bytes = reassemble_es(&packets, VIDEO_PID);
    let markers = bytes.windows(marker.len()).filter(|w| *w == marker);
    assert_eq!(markers.count(), 1);
}

// Crafted tiny keyframes do not multiply large parameter sets.
#[test]
fn tiny_keyframes_do_not_multiply_the_records_sets() {
    let mut avcc = es::avcc(&es::sps_with_reorder(0).nal());
    avcc.truncate(avcc.len() - 6);
    avcc.extend_from_slice(&30_000u16.to_be_bytes());
    avcc.extend([0x68; 30_000]);
    let packets = muxed(&[VIDEO_PID], |mux| {
        mux.set_video_codec(0, Codec::H264).unwrap();
        mux.set_codec_private(0, avcc).unwrap();
        for i in 0..100 {
            let idr = [0, 0, 0, 2, 0x65, 0x88];
            mux.write_frame(0, i * 41_000_000, true, &idr).unwrap();
        }
    });
    let written = reassemble_es(&packets, VIDEO_PID).len();
    assert!((90_000..100_000).contains(&written), "{written} bytes");
}

// A source that keeps the sequence header apart (Matroska) gets it back in the stream.
#[test]
fn a_sequence_header_kept_apart_goes_ahead_of_the_first_keyframe() {
    let vc1 = [
        &[0, 0, 1, 0x0F, 0xC0, 0x11, 0x22][..],
        &[0, 0, 1, 0x0E, 0x33, 0x44],
    ]
    .concat();
    let vc1_picture = vec![0, 0, 1, 0x0D, 0x55, 0x66, 0x77];
    let info = [&[0x28u8; 40][..], &vc1].concat();
    let mpeg2 = es::mpeg2_seq(3, true);
    for (codec, private, header, picture) in [
        (Codec::Mpeg2, mpeg2.clone(), mpeg2, es::mpeg2_pic(1, 3)),
        (Codec::Vc1, info, vc1, vc1_picture),
    ] {
        let written = |first: &[u8]| {
            let packets = muxed(&[VIDEO_PID], |mux| {
                mux.set_video_codec(0, codec).unwrap();
                mux.set_codec_private(0, private.clone()).unwrap();
                mux.write_frame(0, 0, true, first).unwrap();
                mux.write_frame(0, 41_666_667, true, &picture).unwrap();
            });
            reassemble_es(&packets, VIDEO_PID)
        };
        let whole = [&header[..], &picture, &picture].concat();
        assert_eq!(written(&picture), whole, "{codec:?}");
        let own = [&header[..], &picture].concat();
        assert_eq!(written(&own), whole, "{codec:?} with its own header");
    }
}

// A record cut after its SPS is said when the track starts, not again at each keyframe.
#[test]
fn a_truncated_record_is_not_warned_about_at_every_keyframe() {
    let warns = |keyframes: i64| {
        // avcC with one SPS and no PPS count.
        let avcc = vec![1, 0x64, 0, 0x28, 0xFF, 0xE1, 0, 2, 0x67, 0x42];
        let mut sink: Vec<u8> = Vec::new();
        let ((), events) = crate::testlog::capture(|| {
            let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
            mux.set_video_codec(0, Codec::H264).unwrap();
            mux.set_codec_private(0, avcc).unwrap();
            for i in 0..keyframes {
                let idr = [0, 0, 0, 2, 0x65, 0x88];
                mux.write_frame(0, i * 41_000_000, true, &idr).unwrap();
            }
            mux.finish().unwrap();
        });
        events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN && e.message().contains("avcC truncated"))
            .count()
    };
    let once = warns(1);
    assert!(once > 0);
    assert_eq!(warns(3), once);
}

// A keyframe with no whole NAL is left out, so what follows it waits for the next one.
#[test]
fn a_keyframe_that_is_left_out_does_not_arm_the_track() {
    let bad = vec![0, 0, 0, 9, 0x65, 0x88];
    let p = es::length_prefixed(&[vec![0x41, 0x9A, 0x11]]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let (out, cut) = h264_frames(&[
        (true, &bad),
        (false, &p),
        (false, &p),
        (true, &idr),
        (false, &p),
    ]);
    assert_eq!(out.len(), 2);
    assert!(
        out[0].windows(5).any(|w| w == [0, 0, 0, 1, 0x67]),
        "the first picture written carries the SPS"
    );
    assert_eq!(cut, 3, "the keyframe and the two pictures behind it");

    // A track that never arms is still named, and holds no video.
    let mut sink = Vec::new();
    {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID, AUDIO_PID]);
        mux.set_video_codec(0, Codec::H264).unwrap();
        for (i, (key, data)) in [(true, &bad), (false, &p), (false, &p)]
            .into_iter()
            .enumerate()
        {
            mux.write_frame(0, i as i64 * 40_000_000, key, data)
                .unwrap();
        }
        mux.write_frame(1, 0, true, &[0x0B, 0x77, 0x00, 0x00])
            .unwrap();
        mux.finish().unwrap();
        assert!(mux.all_cut(0));
    }
    assert!(pes_payloads(&parse_bd_ts(&sink), VIDEO_PID).is_empty());
}

#[test]
fn video_frames_ahead_of_the_keyframe_are_logged() {
    let mut sink = Vec::new();
    let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
    mux.write_frame(0, 0, false, &fake_hevc_nal(1, 80)).unwrap();
    mux.write_frame(0, 40_000_000, true, &fake_hevc_nal(19, 80))
        .unwrap();
    let (finished, events) = crate::testlog::capture(|| mux.finish());
    finished.unwrap();
    let dropped: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .filter(|e| e.message().contains("before the first keyframe"))
        .map(|e| e.field("dropped"))
        .collect();
    assert_eq!(dropped, [Some("1")]);
}

// The video PES written and the units counted for H.264 frames `(ms, keyframe, data)`.
fn h264_at(frames: &[(i64, bool, &[u8])]) -> (Vec<Vec<u8>>, u64) {
    let sps = es::sps_with_reorder(0);
    let mut sink = Vec::new();
    let cut = {
        let mut mux = TsMuxer::new(&mut sink, &[VIDEO_PID]);
        mux.set_video_codec(0, Codec::H264).unwrap();
        mux.set_codec_private(0, es::avcc(&sps.nal())).unwrap();
        for &(ms, key, data) in frames {
            mux.write_frame(0, ms * 1_000_000, key, data).unwrap();
        }
        mux.finish().unwrap();
        mux.cut_frames()
    };
    (pes_payloads(&parse_bd_ts(&sink), VIDEO_PID), cut)
}

// `h264_at` for frames 40 ms apart.
fn h264_frames(frames: &[(bool, &Vec<u8>)]) -> (Vec<Vec<u8>>, u64) {
    let timed = frames.iter().enumerate();
    let timed: Vec<_> = timed
        .map(|(i, &(key, data))| (i as i64 * 40, key, data.as_slice()))
        .collect();
    h264_at(&timed)
}

#[test]
fn pictures_behind_a_later_lost_keyframe_are_left_out() {
    let p = es::length_prefixed(&[vec![0x41, 0x9A, 0x11]]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    for bad in [vec![0; 64], vec![0, 0, 0, 9, 0x65, 0x88]] {
        let (out, cut) = h264_frames(&[
            (true, &idr),
            (false, &p),
            (true, &bad),
            (false, &p),
            (false, &p),
            (true, &idr),
            (false, &p),
        ]);
        assert_eq!((out.len(), cut), (4, 3), "{bad:?}");
    }
}

// Whole parameter sets ahead of a cut slice do not make a keyframe.
#[test]
fn a_keyframe_whose_slice_is_cut_behind_its_parameter_sets_is_lost() {
    let p = es::length_prefixed(&[vec![0x41, 0x9A, 0x11]]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let mut bad = es::length_prefixed(&[es::sps_with_reorder(0).nal(), vec![0x68, 0xEE]]);
    bad.extend_from_slice(&[0, 0, 0, 9, 0x65, 0x88]);
    let (out, cut) = h264_frames(&[
        (true, &idr),
        (false, &p),
        (true, &bad),
        (false, &p),
        (true, &idr),
    ]);
    assert_eq!((out.len(), cut), (3, 2));
    let (out, cut) = h264_frames(&[(true, &bad), (false, &p), (true, &idr), (false, &p)]);
    assert_eq!((out.len(), cut), (2, 2));
}

#[test]
fn a_zero_filled_first_keyframe_does_not_arm_the_track() {
    let p = es::length_prefixed(&[vec![0x41, 0x9A, 0x11]]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let (out, cut) = h264_frames(&[(true, &vec![0; 64]), (false, &p), (true, &idr), (false, &p)]);
    assert_eq!((out.len(), cut), (2, 2));
    assert!(out[0].windows(5).any(|w| w == [0, 0, 0, 1, 0x67]));
}

// A keyframe that is no IDR takes no leading picture that predicts from a lost GOP.
#[test]
fn leading_pictures_behind_a_lost_keyframe_are_left_out() {
    let p = es::length_prefixed(&[vec![0x41, 0x9A, 0x11]]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let zeros = [0u8; 64];
    let run = |key: &[u8]| {
        let (out, cut) = h264_at(&[
            (0, true, &zeros),
            (1000, true, key),
            (960, false, &p),
            (1040, false, &p),
        ]);
        (out.len(), cut)
    };
    assert_eq!(run(&p), (2, 2));
    assert_eq!(run(&idr), (3, 1));
}

const AC3: [u8; 4] = [0x0B, 0x77, 0, 0];

// Every PES in `packets` arrives at most 1 s ahead of its decode time and never past it.
fn assert_paced(packets: &[TsPacket]) {
    let pes = |p: &&TsPacket| p.pusi && (p.pid == VIDEO_PID || p.pid == AUDIO_PID);
    for p in packets.iter().filter(pes) {
        let (dts, ats) = (decode_time(&p.payload) * 300, u64::from(p.ats));
        assert!(
            ats <= dts && dts - ats <= 27_000_000,
            "PID {:#x}: ATS {ats} vs DTS {dts}",
            p.pid
        );
    }
}

// Where the `n`-th PES of `pid` starts.
fn nth_pes(packets: &[TsPacket], pid: u16, n: usize) -> usize {
    let starts = packets.iter().enumerate();
    starts
        .filter(|(_, p)| p.pusi && p.pid == pid)
        .nth(n)
        .map(|(i, _)| i)
        .expect("a PES")
}

// Sound ahead of the video with a damaged time: the title keeps its own times and clock.
#[test]
fn a_damaged_first_time_does_not_set_the_origin() {
    const HOUR: i64 = 3_600_000_000_000;
    // One damaged PES time stamps every frame of its PES.
    for n in [1usize, 2] {
        let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
            mux.set_program(vec![0x24, 0x81]);
            for k in 0..n as i64 {
                mux.write_frame(1, HOUR + k * 32_000_000, true, &AC3)
                    .unwrap();
            }
            for i in 0..10i64 {
                let pts = 500_000_000 + i * 40_000_000;
                let nal = fake_hevc_nal(if i == 0 { 19 } else { 1 }, 3_000);
                mux.write_frame(0, pts, i == 0, &nal).unwrap();
                mux.write_frame(1, pts, true, &AC3).unwrap();
            }
        });
        let want: Vec<u64> = (0..10).map(|i| H + i * 3_600).collect();
        assert_eq!(all_pts_90k(&packets, VIDEO_PID), want, "{n} damaged");
        let sound = all_pts_90k(&packets, AUDIO_PID);
        assert_eq!(sound[n..], want, "{n} damaged");
        assert_paced(&packets[nth_pes(&packets, VIDEO_PID, 0)..]);
    }
}

// Only a time that nothing confirms gives the origin up: a picture's stands, as does one that
// another track is near.
#[test]
fn a_damaged_low_time_does_not_move_a_sure_origin() {
    const S: i64 = 1_000_000_000;
    let times = |frames: &[(usize, i64)]| {
        let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
            for &(track, pts) in frames {
                let idr = fake_hevc_nal(19, 50);
                let data = if track == 0 { &idr[..] } else { &AC3[..] };
                mux.write_frame(track, pts, true, data).unwrap();
            }
        });
        (
            all_pts_90k(&packets, VIDEO_PID),
            all_pts_90k(&packets, AUDIO_PID),
        )
    };
    let got = times(&[(0, 100 * S), (1, S), (0, 101 * S)]);
    assert_eq!(got, (vec![H, H + 90_000], vec![0]));
    let got = times(&[(1, 100 * S), (0, 101 * S), (1, S), (1, 101 * S)]);
    assert_eq!(got, (vec![H + 90_000], vec![H, 0, H + 90_000]));
}

// One damaged sound time within the reset window moves the clock and the PAT/PMT schedule ahead;
// the next unit of its track brings both back.
#[test]
fn a_clock_moved_by_a_damaged_sound_time_comes_back() {
    let packets = muxed(&[VIDEO_PID, AUDIO_PID], |mux| {
        mux.set_program(vec![0x24, 0x81]);
        for i in 0..100i64 {
            let pts = i * 40_000_000;
            let nal = fake_hevc_nal(if i == 0 { 19 } else { 1 }, 3_000);
            mux.write_frame(0, pts, i == 0, &nal).unwrap();
            let damage = if i == 20 { 9_000_000_000 } else { 0 };
            mux.write_frame(1, pts + damage, true, &AC3).unwrap();
        }
    });
    let (damaged, next) = (
        nth_pes(&packets, AUDIO_PID, 20),
        nth_pes(&packets, AUDIO_PID, 21),
    );
    assert_paced(&packets[..damaged]);
    assert_paced(&packets[next..]);
    let flagged = |p: &&TsPacket| p.pid == PCR_PID && p.af.as_ref().unwrap()[0] & 0x80 != 0;
    assert_eq!(packets.iter().filter(flagged).count(), 1);
    assert_eq!(packets[damaged..next].iter().filter(flagged).count(), 1);
    let pats = packets[next..].iter().filter(|p| p.pid == 0).count();
    assert!(pats >= 20, "{pats} PATs in the 3 s after the return");
}

// PCR packets fill a clock step, but never to many times the input: crafted times restart the
// clock instead. Stills 9.9 s apart keep theirs.
#[test]
fn clock_steps_do_not_multiply_the_input() {
    let stepped = |frames: i64, size: usize| {
        let packets = muxed(&[AUDIO_PID], |mux| {
            mux.set_program(vec![0x81]);
            for i in 0..frames {
                mux.write_frame(0, i * 9_900_000_000, true, &vec![0x0B; size])
                    .unwrap();
            }
        });
        let pcr = packets.iter().filter(|p| p.pid == PCR_PID);
        let flags: Vec<bool> = pcr.map(|p| p.af.as_ref().unwrap()[0] & 0x80 != 0).collect();
        (packets.len(), flags)
    };
    let (packets, flags) = stepped(1_000, 2);
    assert!(packets < 8_000, "{packets} packets for 1000 tiny frames");
    assert!(flags.contains(&true));
    let (_, flags) = stepped(100, 20_000);
    assert!(flags.len() >= 99 * 99, "{} PCRs", flags.len());
    assert!(!flags.contains(&true), "a real gap restarted the clock");
}

// The times written for a base view of `frames` 40 ms apart and for its dependent view, which
// has a unit for each, and the units counted as lost.
fn mvc_written(frames: &[(bool, &[u8])], dependent_first: bool) -> (Vec<u64>, Vec<u64>, u64) {
    let dependent = es::length_prefixed(&[vec![0x74, 0x11, 0x22]]);
    let mut units = Vec::new();
    for (i, &(key, data)) in (0..).zip(frames) {
        let (base, view) = ((0, i, key, data), (1, i, false, &dependent[..]));
        units.extend(if dependent_first {
            [view, base]
        } else {
            [base, view]
        });
    }
    mvc_units_written(&units)
}

// The same from `(track, picture, keyframe, data)`, in this order.
fn mvc_units_written(units: &[(usize, i64, bool, &[u8])]) -> (Vec<u64>, Vec<u64>, u64) {
    let sps = es::sps_with_reorder(0);
    let pids = [VIDEO_PID, VIDEO_PID + 1];
    let mut sink = Vec::new();
    let lost = {
        let mut mux = TsMuxer::new(&mut sink, &pids);
        for track in [0, 1] {
            mux.set_video_codec(track, Codec::H264).unwrap();
        }
        mux.set_codec_private(0, es::avcc(&sps.nal())).unwrap();
        mux.set_mvc_base(1, 0);
        for &(track, i, key, data) in units {
            mux.write_frame(track, i * 40_000_000, key, data).unwrap();
        }
        mux.finish().unwrap();
        mux.cut_frames()
    };
    let packets = parse_bd_ts(&sink);
    let times = |pid| all_pts_90k(&packets, pid);
    (times(pids[0]), times(pids[1]), lost)
}

// A dependent unit predicts from the base picture of its time: it goes with one that was left
// out. Ahead of its base picture, only the unit of the lost keyframe itself is written by then.
#[test]
fn dependent_units_go_with_the_lost_base_pictures() {
    let p = es::length_prefixed(&[vec![0x41, 0x9A, 0x11]]);
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let zeros = [0u8; 64];
    let (key, p, bad) = ((true, &idr[..]), (false, &p[..]), (true, &zeros[..]));
    let at = |shown: &[u64]| shown.iter().map(|i| H + i * 3_600).collect::<Vec<_>>();

    let frames = [key, p, bad, p, p, key, p];
    let got = mvc_written(&frames, false);
    assert_eq!(got, (at(&[0, 1, 5, 6]), at(&[0, 1, 5, 6]), 6));
    let got = mvc_written(&frames, true);
    assert_eq!(got, (at(&[0, 1, 5, 6]), at(&[0, 1, 2, 5, 6]), 5));

    // Without a keyframe at the start; the first time written is the origin.
    let frames = [p, p, key, p];
    let got = mvc_written(&frames, false);
    assert_eq!(got, (at(&[0, 1]), at(&[0, 1]), 0));
    let got = mvc_written(&frames, true);
    assert_eq!(got, (at(&[2, 3]), at(&[0, 2, 3]), 0));
}

// Dependent units far ahead of a base view that lost its keyframe wait for the next one: those
// before it go, and no more than 256 wait.
#[test]
fn dependent_units_wait_for_the_next_base_keyframe() {
    let idr = es::length_prefixed(&[vec![0x65, 0x88, 0x80]]);
    let dependent = es::length_prefixed(&[vec![0x74, 0x11, 0x22]]);
    let zeros = [0u8; 64];
    let run = |ahead: std::ops::Range<i64>, next_key: i64| {
        let mut units = vec![
            (0, 0, true, &idr[..]),
            (1, 0, false, &dependent[..]),
            (0, 1, true, &zeros[..]),
            (1, 1, false, &dependent[..]),
        ];
        units.extend(ahead.map(|i| (1, i, false, &dependent[..])));
        units.push((0, next_key, true, &idr[..]));
        mvc_units_written(&units)
    };
    let at = |shown: Vec<u64>| shown.iter().map(|i| H + i * 3_600).collect::<Vec<_>>();
    assert_eq!(run(2..5, 4), (at(vec![0, 4]), at(vec![0, 4]), 4));
    let kept = std::iter::once(0).chain(46..302).collect();
    assert_eq!(run(2..302, 2), (at(vec![0, 2]), at(kept), 46));
}
