use super::*;
use crate::mux::codec::pts_to_ns;
use crate::packetizer::Packet;
use crate::test_util::parts::pes_packet;

fn make_pes(data: Vec<u8>, pts: Option<i64>) -> Packet {
    pes_packet(0x1100, pts, data)
}

/// A PTS-less PES must continue the timeline from the most recent known base,
/// never snap it back to 0. `pending_pts` going PTS_UNSET (e.g. after a forced
/// flush) previously fell straight to 0; the fallback must instead reach for
/// the projected next-AU start, then the last PES front.
#[test]
fn continuation_base_prefers_a_known_projection_over_zero() {
    let mut parser = DtsParser::new();
    // Fresh current-AU base wins.
    parser.pending_pts = 90_000;
    parser.next_pts_ns = 200_000;
    parser.last_front_pts = 100_000;
    assert_eq!(parser.continuation_base_ns(), 90_000);

    // pending_pts invalidated (post-forced-flush): fall to the projection,
    // NOT to 0.
    parser.pending_pts = PTS_UNSET;
    assert_eq!(
        parser.continuation_base_ns(),
        200_000,
        "an unset pending_pts must continue from the projected next-AU start"
    );

    // No projection either: the last PES front, still not 0.
    parser.next_pts_ns = PTS_UNSET;
    assert_eq!(parser.continuation_base_ns(), 100_000);

    // Nothing known at all: only then is 0 the honest answer.
    parser.last_front_pts = PTS_UNSET;
    assert_eq!(parser.continuation_base_ns(), 0);
}

fn make_dts_core(size: usize) -> Vec<u8> {
    let fsize = size - 1;
    let mut data = vec![0u8; size];
    data[0..4].copy_from_slice(&DTS_CORE_SYNC);
    // byte4: FTYPE(1) SHORT(5) CPF(0) NBLKS-high(0). FTYPE=1 (NORMAL frame);
    // SHORT=31 makes deficit_samples=32=DTS_PCMBLOCK_SAMPLES, required by the
    // decodability gate for a normal frame. (0x80 | (31 << 2) = 0xFC.)
    data[4] = 0x80 | (31u8 << 2);
    // NBLKS = 15 → (15+1)*32 = 512 samples/frame (the DVD/UHD DTS-core norm).
    // NBLKS is byte4 bit0 + byte5 bits7-2; here byte4 bit0 = 0, byte5 = 15<<2.
    data[5] = (15u8 << 2) | ((fsize >> 12) & 0x03) as u8;
    data[6] = ((fsize >> 4) & 0xFF) as u8;
    data[7] = (data[7] & 0x0F) | (((fsize & 0x0F) << 4) as u8);
    // SFREQ = 13 → 48 kHz (byte8 bits5-2). Only when the header byte exists.
    if size > 8 {
        data[8] = 13u8 << 2;
    }
    data
}

// 512 samples @ 48 kHz, rounded to nearest ns — the duration make_dts_core
// frames advance by. (512 * 1e9 + 24000) / 48000 = 10_666_667 ns.
const DTS_CORE_DUR_NS: i64 = (512 * 1_000_000_000 + 48_000 / 2) / 48_000;

// --- stamp_pts: the "same PES, no fresh front timestamp" branch ---

// Third arm: front == last_front_pts, no cursor yet — must stamp the repeated front, not
// collapse to 0.
#[test]
fn stamp_pts_reuses_front_when_no_running_cursor_yet() {
    let mut parser = DtsParser::new();
    parser.last_front_pts = 500;
    parser.next_pts_ns = PTS_UNSET;
    assert_eq!(
        parser.stamp_pts(500, DTS_CORE_DUR_NS),
        500,
        "front == last_front_pts and no cursor yet: stamp with front itself"
    );
}

// --- drain_front: collapsing duplicate offset-0 PTS markers must not leak ---

// `drain_front` must collapse repeated offset-0 PTS markers each time, or `pts_marks` grows
// unbounded across a multi-hour track.
#[test]
fn drain_front_collapses_offset_zero_markers_instead_of_leaking() {
    let mut parser = DtsParser::new();
    for i in 0..200i64 {
        parser.acc.append_unattributed(&[0u8; 5]);
        parser
            .acc
            .mark_here(crate::mux::codec::pesbuf::PesFacts::default().with_pts_ns(i));
        parser
            .acc
            .mark_here(crate::mux::codec::pesbuf::PesFacts::default().with_pts_ns(i));
        parser.drain_front(5);
    }
    assert!(
        parser.acc.mark_count() <= 2,
        "pts_marks must stay bounded across repeated drains, got {}",
        parser.acc.mark_count()
    );
}

// A real EXSS substream (short header form) with an optional false core sync embedded in
// its payload, to prove precise sizing bounds it.
fn make_exss(total: usize, false_core_at: Option<usize>) -> Vec<u8> {
    let mut d = vec![0u8; total];
    d[0..4].copy_from_slice(&DTS_HD_EXT_SYNC);
    // Short form: all header fields 0 except nuExtSSFsize = total - 1, laid
    // out at bit 19 after the sync (byte 6 low 5 bits, byte 7, byte 8 top 3).
    let fsize = (total - 1) as u32;
    d[6] = ((fsize >> 11) & 0x1F) as u8;
    d[7] = ((fsize >> 3) & 0xFF) as u8;
    d[8] = ((fsize & 0x07) << 5) as u8;
    if let Some(at) = false_core_at {
        d[at..at + 4].copy_from_slice(&DTS_CORE_SYNC);
        let fcs = 512u32 - 1; // decode to a plausible core size — fools the heuristic
        d[at + 5] = (d[at + 5] & 0xFC) | ((fcs >> 12) & 0x03) as u8;
        d[at + 6] = ((fcs >> 4) & 0xFF) as u8;
        d[at + 7] = (d[at + 7] & 0x0F) | (((fcs & 0x0F) << 4) as u8);
    }
    d
}

#[test]
fn plausible_false_core_sync_inside_real_exss_does_not_split_au() {
    // EXSS size parse round-trips.
    assert_eq!(exss_frame_size(&make_exss(600, None)), Some(600));

    // AU = core(512) + a REAL EXSS substream whose XLL payload embeds a false
    // DTS core syncword (plausible size 512). Precise EXSS sizing must span
    // the whole extension to the REAL next core, or the extension gets split.
    let core = make_dts_core(512);
    let exss = make_exss(600, Some(40));
    let next = make_dts_core(512);
    let mut buf = core.clone();
    buf.extend_from_slice(&exss);
    buf.extend_from_slice(&next);

    assert!(
        matches!(
            next_core_boundary(&buf, core.len(), &mut BoundaryScan::default()),
            NextCore::Found { end, .. } if end == core.len() + exss.len()
        ),
        "AU must end at the REAL next core (after the full EXSS), not the false sync inside it"
    );
}

#[test]
fn garbage_extension_emits_core_only_but_valid_ext_is_kept() {
    // Damaged source: valid core, then GARBAGE (no core/extension sync) where
    // the extension belongs, then the next core. Must mark ext_clean=false and
    // emit the clean 512-byte CORE alone, draining past the garbage.
    let core = make_dts_core(512);
    let garbage = vec![0xE4, 0x3F, 0xE3, 0x90, 0xCC, 0x6C]; // real head bytes from a damaged stream
    let mut garbage = garbage;
    garbage.extend(std::iter::repeat_n(0xAB, 300));
    let next = make_dts_core(512);
    let mut buf = core.clone();
    buf.extend_from_slice(&garbage);
    buf.extend_from_slice(&next);
    assert!(
        matches!(
            next_core_boundary(&buf, core.len(), &mut BoundaryScan::default()),
            NextCore::Found { end, ext_clean: false } if end == core.len() + garbage.len()
        ),
        "garbage boundary must be flagged unclean"
    );

    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(buf, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2, "the damaged AU's core and the next AU");
    for f in &frames {
        assert_eq!(f.data.len(), 512, "garbage-extension AU emits core only");
        assert_eq!(&f.data[0..4], &DTS_CORE_SYNC);
    }

    // Contrast: a REAL extension sync (even if unsizeable) must be KEPT in
    // full — ext_clean stays true, never downgraded to core-only.
    let mut buf2 = make_dts_core(512);
    buf2.extend_from_slice(&make_dts_ext(256));
    buf2.extend_from_slice(&make_dts_core(512));
    assert!(
        matches!(
            next_core_boundary(&buf2, 512, &mut BoundaryScan::default()),
            NextCore::Found {
                ext_clean: true,
                ..
            }
        ),
        "a recognized extension sync is preserved, not dropped"
    );
}

#[test]
fn parse_empty_pes() {
    let mut parser = DtsParser::new();
    let pes = make_pes(Vec::new(), Some(0));
    assert!(parser.parse(&pes).is_empty());
}

#[test]
fn parse_single_frame() {
    // A single core frame with no following core sync is the LAST access
    // unit — held during streaming (can't know an extension won't follow),
    // then drained on flush() at EOF.
    let mut parser = DtsParser::new();
    let frame = make_dts_core(512);
    let pes = make_pes(frame, Some(90000));
    assert!(parser.parse(&pes).is_empty());
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data.len(), 512);
}

// A fully-buffered trailing core sync whose size is implausible is not a new AU in
// parse() (next_core_boundary rejects it), so EOS must keep it with the AU too.
#[test]
fn implausible_trailing_core_sync_is_kept_at_eos() {
    let mut buf = make_dts_core(512);
    buf.extend_from_slice(&make_exss(64, None));
    let mut fake = make_dts_core(17); // fsize decodes below MIN_CORE_FRAME_BYTES
    fake.resize(40, 0x11);
    buf.extend_from_slice(&fake);
    assert!(matches!(
        next_core_boundary(&buf, 512, &mut BoundaryScan::default()),
        NextCore::None
    ));
    assert_eq!(final_au_end(&buf, 512), buf.len());
}

// An unsizeable extension (declared size < a syncword) makes parse() fall back to
// scanning for the next core; EOS must do the same and drop a truncated next core.
#[test]
fn truncated_core_after_unsizeable_ext_is_dropped_at_eos() {
    let mut ext = make_exss(64, None);
    ext[6] &= 0xE0; // nuExtSSFsize = 0 -> size 1: unsizeable
    ext[7] = 0;
    ext[8] = 0;
    let mut buf = make_dts_core(512);
    buf.extend_from_slice(&ext);
    let trunc = buf.len();
    buf.extend_from_slice(&DTS_CORE_SYNC);
    buf.extend_from_slice(&[0x00, 0x00]);
    assert_eq!(final_au_end(&buf, 512), trunc);
}

// Garbage at the extension boundary: parse() emits the core alone, and so must EOS.
#[test]
fn garbage_after_core_is_dropped_at_eos() {
    let mut buf = make_dts_core(512);
    buf.extend(std::iter::repeat_n(0xAB, 300));
    assert!(matches!(
        next_core_boundary(&buf, 512, &mut BoundaryScan::default()),
        NextCore::None
            | NextCore::Found {
                ext_clean: false,
                ..
            }
    ));
    assert_eq!(final_au_end(&buf, 512), 512);
}

// A run of bogus core syncs must be skipped in one drain, not one memmove per sync.
#[test]
fn bogus_sync_run_is_skipped_in_one_drain() {
    let mut data = Vec::new();
    for _ in 0..200 {
        data.extend_from_slice(&make_dts_core(17)); // size 17 < MIN: bogus
    }
    data.extend_from_slice(&make_dts_core(512));
    data.extend_from_slice(&make_dts_core(512));
    let mut parser = DtsParser::new();
    DRAIN_CALLS.with(|c| c.set(0));
    let frames = parser.parse(&make_pes(data, Some(90_000)));
    assert_eq!(frames.len(), 1);
    let drains = DRAIN_CALLS.with(|c| c.get());
    assert!(drains <= 3, "{drains} drains for one resync");
}

// Through parse(): a PTS-less PES after a discontinuity continues from the
// pre-gap projection instead of restarting the timeline at 0.
#[test]
fn pts_less_pes_after_gap_continues_the_timeline() {
    let mut parser = DtsParser::new();
    let mut first = make_dts_core(512);
    first.extend_from_slice(&make_dts_core(512));
    assert_eq!(parser.parse(&make_pes(first, Some(90_000))).len(), 1);
    let gap = Packet {
        discontinuity: true,
        ..make_pes(make_dts_core(512), None)
    };
    let pre = parser.parse(&gap);
    assert_eq!(pre.len(), 1);
    assert_eq!(pre[0].pts_ns, pts_to_ns(90_000) + DTS_CORE_DUR_NS);
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].pts_ns, pts_to_ns(90_000) + 2 * DTS_CORE_DUR_NS);
}

// A core whose size is not a multiple of 4 is padded to a 4-byte boundary before its
// EXSS; the extension must still be kept.
#[test]
fn exss_after_unaligned_core_is_kept() {
    let core = make_dts_core(2013);
    let mut au = core.clone();
    au.extend_from_slice(&[0, 0, 0]); // pad to 2016
    au.extend_from_slice(&make_exss(64, None));
    let mut buf = au.clone();
    buf.extend_from_slice(&make_dts_core(512));
    assert!(matches!(
        next_core_boundary(&buf, 2013, &mut BoundaryScan::default()),
        NextCore::Found {
            end: 2080,
            ext_clean: true
        }
    ));
    assert_eq!(
        final_au_end(&au, 2013),
        au.len(),
        "EOS keeps the extension too"
    );
    let f = DtsParser::new().parse(&make_pes(buf, Some(0)));
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data, au, "parse() keeps pad + EXSS with the core");
}

// At EOS a truncated extension (sized or 1-3 unidentified bytes) leaves the core alone,
// like garbage; a 1-3 byte core-sync prefix is a truncated new AU and is dropped.
#[test]
fn eos_truncated_tail_is_handled_consistently() {
    let core = make_dts_core(512);
    let exss = make_exss(64, None);
    let mut buf = core.clone();
    buf.extend_from_slice(&exss[..30]);
    assert_eq!(final_au_end(&buf, 512), 512, "truncated sized EXSS dropped");
    let mut buf = core.clone();
    buf.extend_from_slice(&[0xAB, 0xCD]);
    assert_eq!(final_au_end(&buf, 512), 512, "short garbage tail dropped");
    let mut buf = core.clone();
    buf.extend_from_slice(&exss);
    buf.extend_from_slice(&DTS_CORE_SYNC[..2]);
    assert_eq!(final_au_end(&buf, 512), 576, "truncated next core dropped");
}

#[test]
fn truncated_trailing_core_is_dropped_at_eos() {
    // A complete core is held awaiting a next core, but the stream cuts off mid-way
    // into that next core (only sync + 2 bytes arrived — too few to size, so held not
    // emitted during parse). At EOS that truncated trailing core is DROPPED, not spliced onto the final AU: the emitted unit is exactly the complete 512-byte core.
    let mut parser = DtsParser::new();
    let mut stream = make_dts_core(512);
    // Truncated trailing core: sync + 2 bytes (< CORE_HEADER_MIN_BYTES).
    stream.extend_from_slice(&DTS_CORE_SYNC);
    stream.extend_from_slice(&[0x00, 0x00]);

    assert!(
        parser.parse(&make_pes(stream, Some(90000))).is_empty(),
        "core held awaiting next core; truncated tail cannot close it"
    );
    let tail = parser.flush();
    assert_eq!(tail.len(), 1, "exactly the one complete AU is emitted");
    assert_eq!(
        tail[0].data.len(),
        512,
        "the truncated trailing core is dropped, not appended to the AU"
    );
    assert_eq!(&tail[0].data[0..4], &DTS_CORE_SYNC);
}

#[test]
fn parse_frame_spanning_two_pes() {
    let mut parser = DtsParser::new();
    let frame = make_dts_core(512);
    let mid = 256;

    let pes1 = make_pes(frame[..mid].to_vec(), Some(90000));
    assert!(parser.parse(&pes1).is_empty());

    let pes2 = make_pes(frame[mid..].to_vec(), Some(93000));
    assert!(parser.parse(&pes2).is_empty());
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data.len(), 512);
}

#[test]
fn discontinuity_drops_truncated_partial() {
    // B1: a partial core is buffered, then a discontinuity-marked PES carries
    // a fresh one. The partial must be DROPPED, not spliced; the post-gap
    // core is the only AU emitted, with the post-gap PTS.
    let mut parser = DtsParser::new();

    // PES 1: first half of a 512-byte core (no boundary marker).
    let core = make_dts_core(512);
    let pes1 = make_pes(core[..256].to_vec(), Some(90000));
    assert!(parser.parse(&pes1).is_empty(), "partial core held");

    // Concealed gap: a fresh whole core, marked discontinuity.
    let fresh = make_dts_core(512);
    let pes2 = Packet {
        discontinuity: true,
        ..pes_packet(0x1100, Some(99000), fresh.clone())
    };
    assert!(
        parser.parse(&pes2).is_empty(),
        "post-gap core held awaiting next core — NO corrupt partial emitted"
    );

    let tail = parser.flush();
    assert_eq!(tail.len(), 1, "exactly one clean AU across the gap");
    assert_eq!(
        tail[0].data, fresh,
        "AU is the fresh post-gap core, not a splice"
    );
    assert_eq!(
        tail[0].pts_ns,
        pts_to_ns(99000),
        "post-gap AU re-bases to the post-gap PTS, not the stranded pre-gap one"
    );
}

#[test]
fn two_cores_back_to_back_advance_within_one_pes() {
    // Both cores arrive in ONE PES (DVD layout). AU1 keeps the PES PTS; AU2
    // must ADVANCE by one frame duration to stay monotonic — reusing the same
    // PES PTS for both was the "non monotonically increasing dts" bug (1.2.1).
    let mut parser = DtsParser::new();
    let mut stream = make_dts_core(512);
    stream.extend_from_slice(&make_dts_core(640));
    let f = parser.parse(&make_pes(stream, Some(90000)));
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), 512);
    assert_eq!(f[0].pts_ns, pts_to_ns(90000), "AU1 keeps its PES PTS");
    assert_eq!(
        f[0].duration_ns,
        Some(DTS_CORE_DUR_NS as u64),
        "AU1 carries a real frame duration (was None)"
    );
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data.len(), 640);
    assert_eq!(
        tail[0].pts_ns,
        pts_to_ns(90000) + DTS_CORE_DUR_NS,
        "AU2 in the same PES advances one frame duration (monotonic)"
    );
}

#[test]
fn two_aus_flushed_in_one_call_keep_their_own_pts() {
    // core1 in PES A (pts 100), then core2 + core3 in a LATER PES B (pts 200).
    // Processing PES B closes both AU1 (core1) and AU2 (core2, in PES B, so
    // 200) in one parse() call. Guard: AU1 must NOT be overwritten to 200.
    let mut parser = DtsParser::new();

    // PES A: just core1 (held — no following core yet).
    let f0 = parser.parse(&make_pes(make_dts_core(512), Some(90000)));
    assert!(f0.is_empty(), "core1 held awaiting next core");

    // PES B (realistically LATER — far past one frame): core2 + core3.
    // Closes AU1 (core1) and AU2 (core2).
    let mut pes_b = make_dts_core(600);
    pes_b.extend_from_slice(&make_dts_core(640));
    let f = parser.parse(&make_pes(pes_b, Some(190000)));
    assert_eq!(f.len(), 2, "AU1 and AU2 both close in this call");
    assert_eq!(f[0].data.len(), 512, "AU1 = core1");
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000),
        "AU1 keeps PES A's PTS, not the later PES B PTS"
    );
    assert_eq!(f[1].data.len(), 600, "AU2 = core2");
    assert_eq!(
        f[1].pts_ns,
        pts_to_ns(190000),
        "AU2's core is in PES B → attributes to PES B PTS (ahead of the clock, so it wins)"
    );

    // AU3 (core3) drains on flush — 2nd core in PES B, so it advances one
    // frame duration from AU2 to stay monotonic.
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].pts_ns, pts_to_ns(190000) + DTS_CORE_DUR_NS);
}

#[test]
fn second_au_with_core_in_earlier_pes_keeps_that_pts() {
    // core1+core2 arrive in PES A (pts 100); core3 in PES B (pts 200). When PES
    // B closes AU2 (core2, whose core was in PES A), AU2 must keep PES A's
    // 100 — the bug was AU2 inheriting the closing PES's 200.
    let mut parser = DtsParser::new();

    // PES A: core1 + core2. AU1 (core1) emits immediately (core2 boundary);
    // AU2 (core2) held awaiting a third core.
    let mut pes_a = make_dts_core(512);
    pes_a.extend_from_slice(&make_dts_core(600));
    let f = parser.parse(&make_pes(pes_a, Some(90000)));
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].pts_ns, pts_to_ns(90000), "AU1 PES A PTS");

    // PES B: core3 closes AU2 (core2). AU2's core was in PES A, so it's PES
    // A's 2nd frame — advances one duration from AU1, and does NOT inherit
    // the closing PES B PTS.
    let f2 = parser.parse(&make_pes(make_dts_core(640), Some(190000)));
    assert_eq!(f2.len(), 1);
    assert_eq!(f2[0].data.len(), 600, "AU2 = core2");
    assert_eq!(
        f2[0].pts_ns,
        pts_to_ns(90000) + DTS_CORE_DUR_NS,
        "AU2 = 2nd frame of PES A → PES A base + one frame, not the closing PES B PTS"
    );

    // AU3 = core3, whose own core is in PES B → jumps to PES B's PTS.
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(
        tail[0].pts_ns,
        pts_to_ns(190000),
        "AU3 = core3 in PES B → PES B PTS"
    );
}

#[test]
fn dvd_many_cores_one_pes_are_strictly_monotonic() {
    // Punisher-DVD repro: a PES with SEVERAL DTS cores must emit STRICTLY
    // increasing PTSs; the old code stamped every AU with the one PES PTS,
    // rejected by muxers as "non monotonically increasing dts: X >= X".
    let mut parser = DtsParser::new();
    let mut stream = Vec::new();
    for _ in 0..6 {
        stream.extend_from_slice(&make_dts_core(512));
    }
    let mut frames = parser.parse(&make_pes(stream, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 6, "all six cores emitted");
    for w in frames.windows(2) {
        assert!(
            w[1].pts_ns > w[0].pts_ns,
            "consecutive DTS AUs must STRICTLY increase: {} !> {}",
            w[1].pts_ns,
            w[0].pts_ns
        );
    }
    // Each advances by exactly one frame duration, and carries that duration.
    assert_eq!(frames[0].pts_ns, pts_to_ns(90000));
    assert_eq!(frames[1].pts_ns, pts_to_ns(90000) + DTS_CORE_DUR_NS);
    assert_eq!(frames[5].pts_ns, pts_to_ns(90000) + 5 * DTS_CORE_DUR_NS);
    for f in &frames {
        assert_eq!(f.duration_ns, Some(DTS_CORE_DUR_NS as u64));
    }
}

#[test]
fn dts_core_duration_512_samples_48khz() {
    // NBLKS=15 → (15+1)*32 = 512 samples; SFREQ=13 → 48 kHz.
    let core = make_dts_core(512);
    assert_eq!(dts_core_samples(&core), 512);
    assert_eq!(dts_core_sample_rate(&core), 48_000);
    assert_eq!(dts_core_duration_ns(&core), DTS_CORE_DUR_NS as u64);
}

#[test]
fn dts_core_sfreq_reserved_falls_back_to_48k() {
    // A bogus SFREQ index must never yield a zero rate (division) — fall
    // back to 48 kHz.
    let mut core = make_dts_core(512);
    core[8] = 0; // SFREQ = 0 (reserved)
    assert_eq!(dts_core_sample_rate(&core), 48_000);
}

#[test]
fn dts_core_sfreq_table_matches_the_dca_spec() {
    // Lock the SFREQ → sample-rate table to ETSI TS 102 114 Table 6-4. The
    // high-rate triad (48/96/192k at indices 13/14/15) must not shift; a wrong
    // entry computes an N× frame duration, reintroducing PTS drift.
    let mut core = make_dts_core(512);
    let set_sfreq = |c: &mut [u8], idx: u8| c[8] = (c[8] & !0x3C) | ((idx & 0x0F) << 2);
    for (idx, want) in [
        (1u8, 8_000u32),
        (2, 16_000),
        (3, 32_000),
        (6, 11_025),
        (7, 22_050),
        (8, 44_100),
        (11, 12_000),
        (12, 24_000),
        (13, 48_000),
        (14, 96_000),
        (15, 192_000),
    ] {
        set_sfreq(&mut core, idx);
        assert_eq!(
            dts_core_sample_rate(&core),
            want,
            "SFREQ {idx} must be {want} Hz"
        );
    }
}

#[test]
fn new_pes_rebases_to_its_own_pts_no_drift() {
    // Drift-bug regression: a global running clock overshot a track by minutes.
    // A NEW PES BEHIND the running clock must re-base to its OWN timestamp;
    // the mkv muxer nudges AUDIO monotonic at emit — clamping here caused it.
    let mut parser = DtsParser::new();
    // PES A: core1 + core2 (2 frames), pts 90000.
    let mut pes_a = make_dts_core(512);
    pes_a.extend_from_slice(&make_dts_core(600));
    let f = parser.parse(&make_pes(pes_a, Some(90000)));
    assert_eq!(f.len(), 1, "AU1 (core1) emits on the core2 boundary");
    assert_eq!(f[0].pts_ns, pts_to_ns(90000), "AU1 = PES A base");
    // PES B: core3, pts only 500 ticks after PES A — LESS than one frame
    // (960 ticks @ 48 kHz). AU2 (core2, still PES A) advances within PES A;
    // AU3 (core3, PES B) must RE-BASE to PES B's own PTS.
    let f2 = parser.parse(&make_pes(make_dts_core(640), Some(90500)));
    assert_eq!(f2.len(), 1, "AU2 (core2) closes on core3");
    assert_eq!(
        f2[0].pts_ns,
        pts_to_ns(90000) + DTS_CORE_DUR_NS,
        "AU2 = 2nd frame of PES A → advances one frame within PES A"
    );
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(
        tail[0].pts_ns,
        pts_to_ns(90500),
        "AU3 = core3 in PES B → re-bases to PES B's PTS"
    );
    assert_ne!(
        tail[0].pts_ns,
        pts_to_ns(90000) + 2 * DTS_CORE_DUR_NS,
        "must NOT carry the accumulated running clock across a PES (drift)"
    );
}

// Minimal EXSS substream (sync + zero-padding); the parser delimits by the next CORE sync,
// not this extension's own size header.
fn make_dts_ext(size: usize) -> Vec<u8> {
    let mut e = vec![0u8; size];
    e[0..4].copy_from_slice(&DTS_HD_EXT_SYNC);
    e
}

#[test]
fn keeps_dts_hd_extension_in_separate_pes_packets() {
    // Real Blu-ray layout: the DTS core arrives in one PES, then its DTS-HD MA
    // extensions arrive in SEPARATE following PES packets. Must stitch core +
    // all trailing extensions into one AU, not emit lossy core-only frames.
    let mut parser = DtsParser::new();

    // Frame 1: core (512) + two extension substreams (256 + 200).
    assert!(
        parser
            .parse(&make_pes(make_dts_core(512), Some(90000)))
            .is_empty(),
        "core alone: must wait for any following extension"
    );
    assert!(
        parser
            .parse(&make_pes(make_dts_ext(256), Some(91000)))
            .is_empty(),
        "first extension PES: still waiting for the unit to close"
    );
    assert!(
        parser
            .parse(&make_pes(make_dts_ext(200), Some(91500)))
            .is_empty(),
        "second extension PES: unit still not closed (no next core yet)"
    );

    // Frame 2's core PES arrives — that closes frame 1. The emitted unit
    // must be core + BOTH extensions (lossless preserved), and keep the
    // core's PTS, not the extension PES timestamps.
    let f = parser.parse(&make_pes(make_dts_core(512), Some(93000)));
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data.len(),
        512 + 256 + 200,
        "frame must include core + every extension substream"
    );

    // EOF drains frame 2.
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data.len(), 512);
}

#[test]
fn extension_split_across_pes_is_preserved() {
    // An extension substream straddling a PES boundary must still be fully
    // attached to its core.
    let mut parser = DtsParser::new();
    let ext = make_dts_ext(300);
    assert!(
        parser
            .parse(&make_pes(make_dts_core(512), Some(90000)))
            .is_empty()
    );
    assert!(
        parser
            .parse(&make_pes(ext[..150].to_vec(), Some(91000)))
            .is_empty()
    );
    assert!(
        parser
            .parse(&make_pes(ext[150..].to_vec(), Some(91000)))
            .is_empty()
    );
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data.len(), 512 + 300);
}

// A core sync whose `fsize` decodes tiny (< MIN_CORE_FRAME_BYTES): must be drained and
// resynced past, not close an AU at a junk boundary.
fn bogus_tiny_core_sync() -> Vec<u8> {
    // Core sync + zero header bytes. fsize = 0 → core_size = 1 (< 10).
    let mut v = vec![0u8; 10];
    v[0..4].copy_from_slice(&DTS_CORE_SYNC);
    // bytes 5,6,7 left zero → fsize = 0 → dts_core_frame_size = 1.
    assert_eq!(dts_core_frame_size(&v), 1);
    v
}

#[test]
fn bogus_tiny_core_sync_does_not_split_or_drop_real_au() {
    // A real core followed by an extension containing a false core sync whose
    // fsize decodes tiny. The bogus sync must NOT close the AU early or emit
    // a junk frame — skip it and preserve core + extension as one AU.
    let mut parser = DtsParser::new();

    // Frame 1: core(512) + an extension whose body embeds a bogus tiny
    // core sync midway through.
    let mut ext = make_dts_ext(256);
    // Embed the bogus core sync inside the extension body (offset 64).
    let bogus = bogus_tiny_core_sync();
    ext[64..64 + bogus.len()].copy_from_slice(&bogus);

    let mut frame1 = make_dts_core(512);
    frame1.extend_from_slice(&ext);

    // No next REAL core yet → frame 1 held.
    assert!(
        parser.parse(&make_pes(frame1, Some(90000))).is_empty(),
        "bogus tiny core sync must not close the AU; wait for a real core"
    );

    // Frame 2's real core arrives — closes frame 1.
    let f = parser.parse(&make_pes(make_dts_core(640), Some(93000)));
    assert_eq!(f.len(), 1, "exactly one real access unit emitted");
    assert_eq!(
        f[0].data.len(),
        512 + 256,
        "AU must be the full core + extension, not split at the bogus sync"
    );
    assert_eq!(f[0].pts_ns, pts_to_ns(90000), "AU keeps the core's PTS");

    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data.len(), 640);
}

#[test]
fn sub_spec_core_size_is_rejected_as_false_sync() {
    // A core sync whose decoded fsize+1 lands in [CORE_HEADER_MIN_BYTES,
    // MIN_CORE_FRAME_BYTES) — smaller than the 96-byte ETSI spec minimum — is
    // a false sync and must NOT close an AU. 64 sits in the raised reject window.
    let false_size = 64usize;
    assert!(
        (CORE_HEADER_MIN_BYTES..MIN_CORE_FRAME_BYTES).contains(&false_size),
        "test fixture must sit in the widened reject window"
    );
    let mut parser = DtsParser::new();

    // Frame 1: real core(512) + extension that embeds a sub-spec "core sync"
    // whose fsize decodes to 64 bytes.
    let mut ext = make_dts_ext(256);
    let bogus = make_dts_core(false_size); // valid-looking sync, size 64
    ext[64..64 + bogus.len()].copy_from_slice(&bogus);
    let mut frame1 = make_dts_core(512);
    frame1.extend_from_slice(&ext);

    assert!(
        parser.parse(&make_pes(frame1, Some(90000))).is_empty(),
        "sub-spec core size must not close the AU"
    );

    // Real next core closes frame 1 as core + full extension.
    let f = parser.parse(&make_pes(make_dts_core(640), Some(93000)));
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data.len(),
        512 + 256,
        "AU must not be split at the sub-spec false sync"
    );
}

#[test]
fn forced_emit_does_not_corrupt_next_au_pts() {
    // When the buffer exceeds MAX_AU_BYTES with no next core sync, the parser
    // force-emits for forward progress; the current PES is an extension PES
    // (later PTS). The forced path must NOT base the NEXT AU on that PTS.
    let mut parser = DtsParser::new();

    // Core PES at the real PTS, then a giant extension (no next core) that
    // pushes the buffer past MAX_AU_BYTES, forcing an emit.
    let core_pts = 90000i64;
    assert!(
        parser
            .parse(&make_pes(make_dts_core(512), Some(core_pts)))
            .is_empty()
    );
    let ext_pts = 120000i64; // later extension-PES timestamp
    let big_ext = make_dts_ext(MAX_AU_BYTES + 1024);
    let f = parser.parse(&make_pes(big_ext, Some(ext_pts)));
    assert_eq!(f.len(), 1, "oversized buffer force-emits one AU");
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(core_pts),
        "forced AU keeps the core PTS"
    );

    // The next REAL core PES arrives with its own PTS. Its AU must inherit
    // THIS core's PTS, not the prior extension PES timestamp.
    let next_core_pts = 150000i64;
    assert!(
        parser
            .parse(&make_pes(make_dts_core(512), Some(next_core_pts)))
            .is_empty()
    );
    let next_next_pts = 180000i64;
    let f2 = parser.parse(&make_pes(make_dts_core(512), Some(next_next_pts)));
    assert_eq!(f2.len(), 1);
    assert_eq!(
        f2[0].pts_ns,
        pts_to_ns(next_core_pts),
        "AU after a forced emit must use the next core's PTS, not the \
             stale extension PTS"
    );
}

#[test]
fn needmore_past_cap_force_flushes_to_bound_buffer() {
    // A crafted stream whose extension declares a size larger than ever
    // buffered keeps `next_core_boundary` in sustained NeedMore; past
    // MAX_AU_BYTES the force-flush valve must fire, or `buf` grows forever.
    let mut parser = DtsParser::new();

    let core = make_dts_core(512);
    // Short-form EXSS header declaring the maximum 16-bit size (65536 bytes);
    // we buffer only a truncated prefix of it, so the extension is never
    // "fully buffered" and the candidate boundary stays NeedMore.
    let full_ext = make_exss(65536, None);
    assert_eq!(exss_frame_size(&full_ext), Some(65536));

    // Land the total buffer in (MAX_AU_BYTES, core_size + declared_ext_size):
    // 65600 > 65536 fires the cap; 65600 < 512 + 65536 = 66048 keeps NeedMore.
    let total = 65600usize;
    let mut data = core.clone();
    data.extend_from_slice(&full_ext[..total - core.len()]);
    assert!(data.len() > MAX_AU_BYTES, "buffer must exceed the AU cap");
    assert!(
        data.len() < core.len() + 65536,
        "extension must not be fully buffered (sustained NeedMore)"
    );
    assert!(
        matches!(
            next_core_boundary(&data, core.len(), &mut BoundaryScan::default()),
            NextCore::NeedMore
        ),
        "the framing decision at this buffer size is NeedMore past the cap"
    );

    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(
        frames.len(),
        1,
        "NeedMore past the AU cap must force-emit, not stall and balloon the buffer"
    );
    assert!(
        parser.acc.is_empty(),
        "the forced flush drains the buffer instead of growing it unbounded"
    );
}

#[test]
fn codec_private_none() {
    let parser = DtsParser::new();
    assert!(parser.codec_private().is_none());
}

// --- dts_core_frame_size: 14-bit fsize extraction (ETSI TS 102 114) ---

#[test]
fn core_frame_size_bit_layout() {
    // fsize is 14 bits at bits 46-59: byte5[1:0] (high2), byte6 (mid8),
    // byte7[7:4] (low4); returned value is fsize + 1 (on-wire length-1).
    // (1<<12)|(0xFF<<4)|0xF = 0x1FFF → size 8192.
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES];
    d[5] = 0x01;
    d[6] = 0xFF;
    d[7] = 0xF0;
    assert_eq!(dts_core_frame_size(&d), 0x1FFF + 1);
}

#[test]
fn core_frame_size_ignores_unrelated_bits() {
    // Only byte5[1:0] feed fsize; the upper 6 bits of byte5 and the low 4 of
    // byte7 are unrelated. Set those to 1 and confirm they don't leak in.
    // byte5 = 0xFC (low2 = 0), byte6 = 0x01, byte7 = 0x0F (high4 = 0).
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES];
    d[5] = 0xFC; // low 2 bits zero
    d[6] = 0x01;
    d[7] = 0x0F; // high 4 bits zero
    // fsize = (0<<12) | (1<<4) | 0 = 16 → size 17.
    assert_eq!(dts_core_frame_size(&d), 17);
}

#[test]
fn core_frame_size_short_input_zero() {
    // Below CORE_HEADER_MIN_BYTES → 0 (caller rejects via MIN floor).
    assert_eq!(dts_core_frame_size(&[0x7F, 0xFE, 0x80, 0x01]), 0);
    assert_eq!(dts_core_frame_size(&[]), 0);
}

#[test]
fn core_frame_size_max_14bit() {
    // Max fsize 0x3FFF (all 14 bits set) → 16384, the documented upper
    // range bound. byte5 low2 = 0x03, byte6 = 0xFF, byte7 high4 = 0xF0.
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES];
    d[5] = 0x03;
    d[6] = 0xFF;
    d[7] = 0xF0;
    // wait — 0x03<<12 | 0xFF<<4 | 0x0F = 0x3FFF. byte7 high4 0xF0 >> 4 = 0xF.
    assert_eq!(dts_core_frame_size(&d), 0x3FFF + 1);
}

// --- dts_core_samples / dts_core_sample_rate: header-length boundary ---

#[test]
fn dts_core_samples_reads_nblks_high_bit_from_byte4_bit0() {
    // NBLKS is 7 bits: byte4 bit0 is the HIGH bit (<<6), byte5>>2 the low 6.
    // With byte4 bit0 set and byte5 = 0, nblks = 64 (not 0); a `<<` -> `>>`
    // typo on byte4 (always 0) would collapse samples from 2080 to 32.
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES];
    d[4] = 0x01;
    d[5] = 0x00;
    assert_eq!(dts_core_samples(&d), (64 + 1) * 32);
}

#[test]
fn dts_core_samples_and_sample_rate_decode_at_exact_header_min_length() {
    // The guard is `data.len() < CORE_HEADER_MIN_BYTES`; exactly 10 bytes must
    // still read as a real header (index 8, SFREQ, is in bounds). Use non-
    // fallback NBLKS/SFREQ so a `<` -> `<=` typo is visible, not masked.
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES];
    d[4] = 0x00;
    d[5] = 0x00; // nblks = 0 -> 32 samples, not the 512 fallback
    d[8] = 6u8 << 2; // SFREQ = 6 -> 11_025 Hz, not the 48_000 fallback
    assert_eq!(d.len(), CORE_HEADER_MIN_BYTES);
    assert_eq!(dts_core_samples(&d), 32);
    assert_eq!(dts_core_sample_rate(&d), 11_025);
}

#[test]
fn dts_core_samples_and_sample_rate_decode_past_header_min_length_too() {
    // A `<` -> `>` typo on the same guard takes the FALLBACK path once len
    // exceeds CORE_HEADER_MIN_BYTES — every real core frame would silently
    // report the 512-sample/48kHz fallback. Use a buffer twice the minimum.
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES * 2];
    d[4] = 0x00;
    d[5] = 0x00; // nblks = 0 -> 32 samples
    d[8] = 6u8 << 2; // SFREQ = 6 -> 11_025 Hz
    assert!(d.len() > CORE_HEADER_MIN_BYTES);
    assert_eq!(dts_core_samples(&d), 32);
    assert_eq!(dts_core_sample_rate(&d), 11_025);
}

// --- next_core_boundary: SYNCWORD_BYTES length guard ---

// The `buf.len() < pos + SYNCWORD_BYTES` guard must be strict `<`: at exactly that length
// the sync IS fully present.
#[test]
fn next_core_boundary_exact_syncword_length_is_not_need_more() {
    let core = make_dts_core(MIN_CORE_FRAME_BYTES);
    let mut buf = core.clone();
    buf.extend_from_slice(&DTS_HD_EXT_SYNC); // exactly 4 bytes, nothing more
    let result = next_core_boundary(&buf, core.len(), &mut BoundaryScan::default());
    assert!(
        matches!(result, NextCore::None),
        "expected None (recognized-but-unsizeable extension sync with \
             nothing after it), got a different variant"
    );
}

// --- find_sync ---

// make_exss with static fields: refclock code `rc`, frame-duration code `dc`.
fn make_exss_dur(total: usize, rc: u8, dc: u8) -> Vec<u8> {
    let mut d = make_exss(total, None);
    d[8] |= 0x10 | (rc << 2) | (dc >> 1);
    d[9] |= (dc & 1) << 7;
    d
}

#[test]
fn exss_only_stream_yields_one_frame_per_exss_with_header_duration() {
    let mut parser = DtsParser::new();
    let mut d = make_exss_dur(200, 2, 1); // 1024 samples @ 48 kHz
    d.extend_from_slice(&make_exss_dur(300, 2, 1));
    let mut frames = parser.parse(&make_pes(d, Some(90_000)));
    // A later PES with its own PTS re-bases; the last frame emits without a follower.
    frames.extend(parser.parse(&make_pes(make_exss_dur(250, 2, 1), Some(99_000))));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 3);
    let dur = (1024u64 * 1_000_000_000 + 24_000) / 48_000;
    assert_eq!(frames[0].data.len(), 200);
    assert_eq!(frames[1].data.len(), 300);
    assert_eq!(frames[2].data.len(), 250);
    assert_eq!(frames[0].pts_ns, pts_to_ns(90_000));
    assert_eq!(frames[1].pts_ns, pts_to_ns(90_000) + dur as i64);
    assert_eq!(frames[2].pts_ns, pts_to_ns(99_000));
    for f in &frames {
        assert_eq!(f.duration_ns, Some(dur));
    }
    assert_eq!(parser.dropped_frames(), 0);
}

#[test]
fn exss_duration_uses_ref_clock_rate() {
    let mut parser = DtsParser::new();
    // No static fields and nothing seen yet: 512 samples at 48 kHz.
    assert_eq!(parser.exss_duration_ns(&make_exss(64, None)), 10_666_667);
    let dur = (2048u64 * 1_000_000_000 + 22_050) / 44_100;
    assert_eq!(parser.exss_duration_ns(&make_exss_dur(64, 1, 3)), dur);
    // A later frame without static fields inherits the last parsed timing.
    assert_eq!(parser.exss_duration_ns(&make_exss(64, None)), dur);
}

// Reviewer case: a DTS-HD MA stream missing its first two cores (two orphan EXSS
// PES), then core+EXSS pairs, must frame core AUs, not latch EXSS-only mode.
#[test]
fn lost_leading_cores_do_not_trap_dts_hd_in_exss_only_mode() {
    let mut parser = DtsParser::new();
    let mut frames = Vec::new();
    let mut pts = 90_000;
    for _ in 0..2 {
        frames.extend(parser.parse(&make_pes(make_exss(64, None), Some(pts))));
        pts += 960;
    }
    for _ in 0..4 {
        frames.extend(parser.parse(&make_pes(make_dts_core(512), Some(pts))));
        frames.extend(parser.parse(&make_pes(make_exss(64, None), Some(pts + 1))));
        pts += 960;
    }
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 4);
    for f in &frames {
        assert_eq!(&f.data[..4], &DTS_CORE_SYNC, "every AU is a core AU");
        assert_eq!(f.data.len(), 512 + 64);
    }
    assert_eq!(parser.dropped_frames(), 0);
}

// Even once latched, a valid core sync ahead of the next EXSS leaves EXSS-only mode.
#[test]
fn core_sync_unlatches_exss_only_mode() {
    let mut parser = DtsParser::new();
    let mut d = Vec::new();
    for _ in 0..3 {
        d.extend_from_slice(&make_exss(64, None));
    }
    let mut frames = parser.parse(&make_pes(d, Some(90_000)));
    assert_eq!(frames.len(), 3);
    assert!(parser.exss_only);
    for i in 0..3 {
        let mut au = make_dts_core(512);
        au.extend_from_slice(&make_exss(64, None));
        frames.extend(parser.parse(&make_pes(au, Some(99_000 + i * 960))));
    }
    frames.extend(parser.flush());
    assert!(!parser.exss_only);
    assert_eq!(frames.len(), 6);
    for f in &frames[3..] {
        assert_eq!(&f.data[..4], &DTS_CORE_SYNC);
        assert_eq!(f.data.len(), 512 + 64);
    }
}

// Bytes skipped while resyncing in EXSS-only mode are tallied as drops.
#[test]
fn exss_only_resync_junk_is_counted_as_a_drop() {
    let mut parser = DtsParser::new();
    let mut d = Vec::new();
    for _ in 0..3 {
        d.extend_from_slice(&make_exss(64, None));
    }
    d.extend_from_slice(&[0xAB; 20]);
    d.extend_from_slice(&make_exss(64, None));
    let frames = parser.parse(&make_pes(d, Some(90_000)));
    assert_eq!(frames.len(), 4);
    assert_eq!(parser.dropped_frames(), 1);
}

#[test]
fn extension_only_first_pes_of_dts_hd_is_not_a_drop() {
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(make_exss(64, None), Some(80_000)));
    let mut core = make_dts_core(512);
    core.extend_from_slice(&make_exss(64, None));
    core.extend_from_slice(&make_dts_core(512));
    frames.extend(parser.parse(&make_pes(core, Some(90_000))));
    frames.extend(parser.flush());
    assert_eq!(parser.dropped_frames(), 0);
    assert_eq!(frames.len(), 2);
    assert_eq!(&frames[0].data[..4], &DTS_CORE_SYNC);
}

#[test]
fn find_sync_locates_core() {
    let mut d = vec![0xAA, 0xBB];
    d.extend_from_slice(&DTS_CORE_SYNC);
    assert_eq!(find_sync(&d, &DTS_CORE_SYNC), Some(2));
}

#[test]
fn find_sync_short_input_none() {
    // < 4 bytes can't hold a 4-byte sync.
    assert_eq!(find_sync(&[0x7F, 0xFE, 0x80], &DTS_CORE_SYNC), None);
    assert_eq!(find_sync(&[], &DTS_CORE_SYNC), None);
}

#[test]
fn find_sync_partial_match_not_false_positive() {
    // First 3 sync bytes then a wrong 4th must not match.
    assert_eq!(find_sync(&[0x7F, 0xFE, 0x80, 0x00], &DTS_CORE_SYNC), None);
}

// --- next_core_boundary: candidate validation ---

#[test]
fn next_core_needs_more_when_candidate_header_truncated() {
    // A second core sync appears but fewer than CORE_HEADER_MIN_BYTES follow
    // it, so its size can't be judged (NeedMore → parse() breaks and waits).
    // Build core(512) + a bare 2nd sync with only the 4 syncword bytes.
    let mut parser = DtsParser::new();
    let mut data = make_dts_core(512);
    data.extend_from_slice(&DTS_CORE_SYNC); // 2nd sync, header truncated
    let f = parser.parse(&make_pes(data, Some(90000)));
    assert!(
        f.is_empty(),
        "candidate sync with truncated header must NOT close the AU yet"
    );
    // The first core's bytes are still buffered awaiting the verdict — not
    // dropped, not emitted.
    assert!(
        parser.acc.len() >= 512,
        "core1 retained while candidate boundary is undecided"
    );
}

#[test]
fn multiple_false_syncs_in_extension_all_skipped() {
    // An extension body with SEVERAL byte sequences matching the core syncword
    // but decoding to sub-spec sizes must ALL be skipped; guards the loop in
    // next_core_boundary that advances `from = pos + 4` past each false sync.
    let mut parser = DtsParser::new();
    let mut ext = make_dts_ext(400);
    // Embed three bogus tiny core syncs at offsets 50, 150, 250.
    for &off in &[50usize, 150, 250] {
        ext[off..off + 4].copy_from_slice(&DTS_CORE_SYNC);
        // leave header bytes zero → fsize decodes to 1 → bogus.
    }
    let mut frame1 = make_dts_core(512);
    frame1.extend_from_slice(&ext);
    assert!(
        parser.parse(&make_pes(frame1, Some(90000))).is_empty(),
        "no real next core yet → AU held despite 3 false syncs"
    );
    let f = parser.parse(&make_pes(make_dts_core(640), Some(93000)));
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data.len(),
        512 + 400,
        "AU spans the full extension, not split at any false sync"
    );
}

#[test]
fn leading_junk_before_core_is_dropped() {
    // Bytes before the first core sync are not part of any AU and must be
    // dropped (drain_front(start)). Prepend junk, then core1 + core2.
    let mut parser = DtsParser::new();
    let mut data = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x12];
    data.extend_from_slice(&make_dts_core(512));
    data.extend_from_slice(&make_dts_core(640));
    let f = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(f.len(), 1, "AU1 closes at core2");
    assert_eq!(
        f[0].data.len(),
        512,
        "leading junk dropped — AU is exactly the core, no prefix bytes"
    );
}

#[test]
fn no_core_sync_keeps_only_three_byte_tail() {
    // With no core sync at all, the parser retains at most a 3-byte tail so a
    // sync split across PES packets can complete. Feed 4 junk bytes; tail
    // must shrink to 3 (drain_front(len-3)).
    let mut parser = DtsParser::new();
    let f = parser.parse(&make_pes(vec![0x11, 0x22, 0x33, 0x44], Some(90000)));
    assert!(f.is_empty());
    assert_eq!(parser.acc.len(), 3, "only a 3-byte resync tail retained");
    assert_eq!(parser.acc.as_slice(), &[0x22, 0x33, 0x44]);
}

#[test]
fn core_sync_split_across_pes_reassembles() {
    // The 4-byte core sync straddling a PES boundary must still be found:
    // 3 sync bytes retained as tail, the 4th + body arrive next PES.
    let mut parser = DtsParser::new();
    let core = make_dts_core(512);
    // PES 1: just the first 3 bytes of the sync.
    assert!(
        parser
            .parse(&make_pes(core[..3].to_vec(), Some(90000)))
            .is_empty()
    );
    assert_eq!(parser.acc.len(), 3, "3-byte sync prefix retained");
    // PES 2: the 4th sync byte + the rest of core1, then a 2nd core to close.
    let mut rest = core[3..].to_vec();
    rest.extend_from_slice(&make_dts_core(640));
    let f = parser.parse(&make_pes(rest, None));
    assert_eq!(f.len(), 1, "split-sync core recovered and closed");
    assert_eq!(f[0].data.len(), 512);
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000),
        "AU keeps the PTS of the PES that began the sync"
    );
}

#[test]
fn core_header_incomplete_waits() {
    // A core sync with fewer than CORE_HEADER_MIN_BYTES buffered can't be
    // sized → parse() breaks and waits, emitting nothing.
    let mut parser = DtsParser::new();
    let mut data = DTS_CORE_SYNC.to_vec();
    data.extend_from_slice(&[0x00, 0x00, 0x00]); // only 7 bytes total < 10
    assert!(parser.parse(&make_pes(data, Some(90000))).is_empty());
    assert!(!parser.acc.is_empty(), "partial core header retained");
}

#[test]
fn flush_rejects_sub_spec_core() {
    // flush must reject a buffered "core" whose decoded size is below the
    // 96-byte ETSI spec floor (a false sync), never emitting it.
    let mut parser = DtsParser::new();
    // A sync sized to 17 bytes (< MIN_CORE_FRAME_BYTES) with 17 bytes buffered.
    let mut d = vec![0u8; 17];
    d[0..4].copy_from_slice(&DTS_CORE_SYNC);
    d[6] = 0x01; // fsize → 16 → size 17
    parser.acc.seed(&d);
    assert!(parser.flush().is_empty(), "sub-spec core rejected at flush");
    assert_eq!(
        parser.dropped_frames(),
        0,
        "a false sync is not an access unit"
    );
}

#[test]
fn flush_rejects_core_extending_past_buffer() {
    // A valid-sized core header but with fewer bytes buffered than the
    // declared size must be dropped (never emit fewer bytes than declared).
    let mut parser = DtsParser::new();
    let core = make_dts_core(512);
    parser.acc.seed(&core[..300]); // header says 512, only 300 present
    assert!(
        parser.flush().is_empty(),
        "incomplete core not emitted truncated"
    );
}

#[test]
fn flush_empty_buffer_is_empty() {
    let mut parser = DtsParser::new();
    assert!(parser.flush().is_empty());
}

#[test]
fn flush_partial_sync_tail_dropped() {
    // A bare partial-sync tail (not at offset 0 / not a full core) is dropped.
    let mut parser = DtsParser::new();
    parser.acc.seed(&[0x7F, 0xFE, 0x80]); // 3 of 4 sync bytes
    assert!(parser.flush().is_empty());
    assert!(parser.acc.is_empty(), "buffer cleared on flush");
}

#[test]
fn min_core_frame_bytes_boundary_accepts_96() {
    // A core sized to exactly MIN_CORE_FRAME_BYTES (96) is the smallest
    // valid core and must be accepted. core(96) + core(640) closes AU1=96.
    let mut parser = DtsParser::new();
    let mut data = make_dts_core(MIN_CORE_FRAME_BYTES);
    data.extend_from_slice(&make_dts_core(640));
    let f = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), MIN_CORE_FRAME_BYTES);
}

#[test]
fn core_one_below_min_is_rejected() {
    // A core decoding to 95 bytes (one below the 96-byte floor) is a false
    // sync: skip its 4 syncword bytes and resync to the next real core.
    let mut parser = DtsParser::new();
    let mut data = make_dts_core(MIN_CORE_FRAME_BYTES - 1); // size 95, false
    // Real core right after (so resync finds it).
    data.extend_from_slice(&make_dts_core(512));
    data.extend_from_slice(&make_dts_core(640)); // closes the real AU
    let f = parser.parse(&make_pes(data, Some(90000)));
    // The 95-byte false core is skipped; AU1 is the real 512 core.
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data.len(),
        512,
        "sub-floor sync skipped, real 512 core is AU1"
    );
}

// A structurally-valid but UNDECODABLE core (LFE flag = reserved 3): sizes/syncs normally,
// fails the header validity check.
fn make_bad_dts_core(size: usize) -> Vec<u8> {
    let mut d = make_dts_core(size);
    assert!(
        core_header_drop_reason(&d).is_none(),
        "base core is decodable"
    );
    d[10] |= 0x06; // LFE flag = 3 (invalid)
    assert_eq!(
        core_header_drop_reason(&d),
        Some(DropReason::LfeFlag),
        "invalid-LFE core must be judged undecodable"
    );
    d
}

#[test]
fn valid_stream_drops_nothing() {
    // A clean stream of decodable cores must pass the gate untouched — the
    // detector follows the spec's validity rules exactly, so zero false
    // positives.
    let mut parser = DtsParser::new();
    let mut stream = Vec::new();
    for _ in 0..5 {
        stream.extend_from_slice(&make_dts_core(512));
    }
    let mut frames = parser.parse(&make_pes(stream, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 5, "all five cores emitted");
    assert_eq!(parser.dropped_frames(), 0, "nothing dropped");
    assert_eq!(parser.dropped_duration_ns(), 0);
}

#[test]
fn undecodable_core_is_dropped_and_counted() {
    // A single undecodable core between good ones is dropped; the survivors
    // are emitted and the drop is counted.
    let mut parser = DtsParser::new();
    let mut stream = make_dts_core(512);
    stream.extend_from_slice(&make_bad_dts_core(512));
    stream.extend_from_slice(&make_dts_core(640));
    let mut frames = parser.parse(&make_pes(stream, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2, "the bad core is dropped, two survive");
    assert_eq!(frames[0].data.len(), 512);
    assert_eq!(frames[1].data.len(), 640);
    assert_eq!(parser.dropped_frames(), 1);
    assert_eq!(
        parser.dropped_duration_ns(),
        DTS_CORE_DUR_NS as u64,
        "one frame's worth of audio silence introduced"
    );
}

#[test]
fn drop_preserves_av_sync_no_shift() {
    // THE INVARIANT: dropping an undecodable AU must never shift the audio
    // that follows. good/bad/good in ONE PES: the trailing good core keeps
    // the EXACT PTS it would have had with no drop — a gap, not a shift.
    let mut parser = DtsParser::new();
    let mut stream = make_dts_core(512); // c1: good
    stream.extend_from_slice(&make_bad_dts_core(512)); // c2: undecodable
    stream.extend_from_slice(&make_dts_core(640)); // c3: good
    let mut frames = parser.parse(&make_pes(stream, Some(90000)));
    frames.extend(parser.flush());

    assert_eq!(frames.len(), 2, "c2 dropped; c1 and c3 survive");
    let base = pts_to_ns(90000);
    assert_eq!(frames[0].pts_ns, base, "c1 keeps the PES base PTS");
    assert_eq!(
        frames[1].pts_ns,
        base + 2 * DTS_CORE_DUR_NS,
        "c3 keeps its TRUE timeline (base + 2 frames) — the drop is a gap, not a shift"
    );
    // The gap between the survivors is exactly the dropped frame's duration
    // beyond the normal one-frame spacing.
    assert_eq!(
        frames[1].pts_ns - frames[0].pts_ns,
        2 * DTS_CORE_DUR_NS,
        "surviving AUs are spaced by the real timeline including the dropped frame's slot"
    );
    assert_eq!(parser.dropped_frames(), 1);
}

#[test]
fn whole_track_poison_drops_remainder() {
    // A track dominated by undecodable frames is judged too damaged to mux:
    // once the >50% verdict fires (after the minimum sample count), the
    // whole track — including any later good frames — is dropped.
    let mut parser = DtsParser::new();
    let mut stream = Vec::new();
    // 300 AUs, ~2/3 undecodable → well over the 50% threshold and the
    // 200-AU minimum.
    for i in 0..300 {
        if i % 3 == 0 {
            stream.extend_from_slice(&make_dts_core(512));
        } else {
            stream.extend_from_slice(&make_bad_dts_core(512));
        }
    }
    // A trailing burst of GOOD cores that must be dropped once poisoned.
    for _ in 0..20 {
        stream.extend_from_slice(&make_dts_core(512));
    }
    let mut frames = parser.parse(&make_pes(stream, Some(90000)));
    frames.extend(parser.flush());
    assert!(
        parser.tally.is_poisoned(),
        "track poisoned by >50% drop rate"
    );
    // Once poisoned, later good cores are dropped too, so the kept count
    // (kept = emitted survivors) is far below the ~120 good cores present.
    let kept = frames.len() as u64;
    assert!(
        kept < 120,
        "post-poison good frames also dropped (kept={kept})"
    );
    assert!(parser.dropped_frames() > 150, "majority dropped");
}

#[test]
// The loop variable is the DOMAIN VALUE checked (a DTS SFREQ code), not a
// collection cursor: `.iter().enumerate()` would rename it to `i` and read worse.
#[allow(clippy::needless_range_loop)]
fn sr_validity_table_marks_reserved_codes() {
    // The core-header sample-rate validity table must have ZERO (reject) at
    // exactly the reserved SFREQ codes {0,4,5,9,10} and a real rate
    // elsewhere — this is what drives the invalid-sample-rate rejection.
    for code in 0..16usize {
        let reserved = matches!(code, 0 | 4 | 5 | 9 | 10);
        assert_eq!(
            DTS_CORE_SR_VALID[code] == 0,
            reserved,
            "SFREQ code {code} reserved={reserved}"
        );
    }
}

#[test]
fn every_core_header_error_class_is_detected() {
    // Exercise each header-validity rejection so the gate stays faithful to
    // the spec. Start from a decodable core and corrupt one field at a time.
    let good = make_dts_core(512);
    assert_eq!(core_header_drop_reason(&good), None);

    // deficit_samples != 32: clear SHORT (byte4 bits6-2) → deficit = 1.
    let mut d = good.clone();
    d[4] &= !0x7C;
    assert_eq!(
        core_header_drop_reason(&d),
        Some(DropReason::DeficitSamples)
    );

    // npcmblocks not a multiple of 8: NBLKS low bits (byte5 bits7-2) → 14
    // (npcmblocks=15, 15 & 7 = 7 ≠ 0).
    let mut d = good.clone();
    d[5] = (d[5] & 0x03) | (14u8 << 2);
    assert_eq!(core_header_drop_reason(&d), Some(DropReason::PcmBlocks));

    // audio_mode reserved (>= 16): AMODE = byte7 bits3-0 + byte8 bits7-6. Set
    // high nibble to 0xF → audio_mode = 60, a genuinely RESERVED code a
    // decoder rejects (10-15 are LEGAL, see legal_multichannel_amode_is_not_dropped).
    let mut d = good.clone();
    d[7] |= 0x0F;
    assert_eq!(core_header_drop_reason(&d), Some(DropReason::Amode));

    // sample_rate reserved: SFREQ (byte8 bits5-2) = 0.
    let mut d = good.clone();
    d[8] &= !0x3C;
    assert_eq!(core_header_drop_reason(&d), Some(DropReason::SampleRate));

    // lfe_present == 3: LFE is byte10 bits2-1.
    let mut d = good.clone();
    d[10] |= 0x06;
    assert_eq!(core_header_drop_reason(&d), Some(DropReason::LfeFlag));

    // pcmr_code reserved (7): pcmr is byte11 bit0 + byte12 bits7-6 → set all
    // three to 1 (code 7 → DTS_CORE_PCMR_BITS[7] = 0, a reserved PCMR code).
    let mut d = good.clone();
    d[11] |= 0x01;
    d[12] |= 0xC0;
    assert_eq!(core_header_drop_reason(&d), Some(DropReason::PcmRes));
}

// CPF=1 inserts a 16-bit header CRC before the PCM resolution; the gate must skip exactly
// those bits. PCMR sits at absolute bits 95..=97 without the CRC, 111..=113 with it.
#[test]
fn a_crc_protected_core_header_reads_pcmr_after_the_16_crc_bits() {
    let mut crc = make_dts_core(512);
    crc[4] |= 0x02; // CPF
    // The CRC bits are arbitrary, and set to a reserved code where PCMR sits without it.
    crc[11] |= 0x01;
    crc[12] = 0xFF;
    crc[13] |= 0xFE;
    assert_eq!(core_header_drop_reason(&crc), None);

    // Decodable PCMR 3 whose trailing neighbours would read as reserved code 4 if the
    // skip ran two bits long.
    let mut d = make_dts_core(512);
    d[4] |= 0x02;
    d[14] |= 0xC0;
    assert_eq!(core_header_drop_reason(&d), None);

    // Reserved PCMR 7 is found at the shifted position.
    let mut d = make_dts_core(512);
    d[4] |= 0x02;
    d[13] |= 0x01;
    d[14] |= 0xC0;
    assert_eq!(core_header_drop_reason(&d), Some(DropReason::PcmRes));
}

// Substreams over 64 KiB use the long header form (12-bit header size, 20-bit Fsize).
fn long_form_exss(total: usize, static_fields: Option<(&str, &str)>) -> Vec<u8> {
    let mut bits = format!(
        "{}{}1{}{:020b}",
        "0".repeat(8),
        "00",
        "0".repeat(12),
        total - 1
    );
    if let Some((rate, dur)) = static_fields {
        bits.push_str(&format!("1{rate}{dur}"));
    }
    while bits.len() % 8 != 0 {
        bits.push('0');
    }
    let mut d = vec![0u8; total.max(4 + bits.len() / 8)];
    d[0..4].copy_from_slice(&DTS_HD_EXT_SYNC);
    for (i, chunk) in bits.as_bytes().chunks(8).enumerate() {
        d[4 + i] = u8::from_str_radix(std::str::from_utf8(chunk).unwrap(), 2).unwrap();
    }
    d
}

#[test]
fn exss_long_header_form_sizes_and_times_substreams_over_64_kib() {
    let d = long_form_exss(70_000, Some(("10", "001")));
    assert_eq!(exss_frame_size(&d), Some(70_000));
    assert_eq!(exss_timing(&d), Some((1024, 48_000)));
    let d = long_form_exss(1_000_000, None);
    assert_eq!(exss_frame_size(&d), Some(1_000_000));
    assert_eq!(exss_timing(&d), None);
}

#[test]
fn legal_multichannel_amode_is_not_dropped() {
    // ETSI TS 102 114 §5.3.1: AMODE is 6 bits with 16 LEGAL codes (0-15), only
    // 16-63 reserved; codes 10-15 are decodable 6/7/8-channel layouts. The
    // gate must KEEP them — dropping a legal multichannel core silences audio.
    fn set_amode(core: &mut [u8], amode: u32) {
        // audio_mode = (byte7 & 0x0F) << 2 | (byte8 >> 6).
        core[7] = (core[7] & 0xF0) | ((amode >> 2) & 0x0F) as u8;
        core[8] = (core[8] & 0x3F) | (((amode & 0x03) << 6) as u8);
    }

    // Every legal code 0-15 is kept — the range is a literal (NOT
    // DTS_AMODE_COUNT) so reverting the bound to 10 makes 10-15 fail here.
    for amode in 0u32..16 {
        let mut core = make_dts_core(512);
        set_amode(&mut core, amode);
        assert_eq!(
            core_header_drop_reason(&core),
            None,
            "legal AMODE {amode} must not be dropped"
        );
    }
    // The first reserved code (16) and above are still rejected.
    for amode in [16u32, 40, 63] {
        let mut core = make_dts_core(512);
        set_amode(&mut core, amode);
        assert_eq!(
            core_header_drop_reason(&core),
            Some(DropReason::Amode),
            "reserved AMODE {amode} must be dropped"
        );
    }
}

/// Set FTYPE (byte4 bit7: 1 = normal, 0 = termination) and the 5-bit SHORT
/// field (byte4 bits6-2), leaving CPF and the NBLKS high bit (bits1-0) intact.
/// `deficit_samples = short_field + 1`.
fn set_ftype_short(core: &mut [u8], normal: bool, short_field: u8) {
    core[4] = (core[4] & 0x03) | ((normal as u8) << 7) | ((short_field & 0x1F) << 2);
}

#[test]
fn termination_frame_with_small_deficit_is_kept() {
    // ETSI TS 102 114: a normal frame carries a full 32-sample PCM block, but
    // a TERMINATION frame (FTYPE=0) may legally carry fewer and is decodable.
    // It must NOT be dropped — that would silence the last frame of a stream.
    let mut core = make_dts_core(512);
    set_ftype_short(&mut core, false, 10); // termination, deficit = 11 (< 32)
    assert_eq!(
        core_header_drop_reason(&core),
        None,
        "a termination frame with a small deficit is decodable and must be kept"
    );
    // End-to-end: a termination frame closed by a following core survives.
    let mut term = make_dts_core(512);
    set_ftype_short(&mut term, false, 5); // deficit = 6
    let mut stream = term;
    stream.extend_from_slice(&make_dts_core(640));
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(stream, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2, "termination frame is emitted, not dropped");
    assert_eq!(frames[0].data.len(), 512);
    assert_eq!(parser.dropped_frames(), 0);
}

#[test]
fn normal_frame_with_wrong_deficit_is_dropped() {
    // The other side of the FTYPE gate: a NORMAL frame (FTYPE=1) whose
    // deficit-sample field is not 32 is genuinely undecodable and must be
    // dropped. Guards against the fix over-relaxing into "never check deficit".
    let mut core = make_dts_core(512);
    set_ftype_short(&mut core, true, 10); // normal, deficit = 11 (!= 32)
    assert_eq!(
        core_header_drop_reason(&core),
        Some(DropReason::DeficitSamples),
        "a normal frame with deficit != 32 is undecodable and must be dropped"
    );
}

#[test]
fn reserved_bit_set_is_not_dropped() {
    // The bit after RATE is RESERVED (ETSI TS 102 114); both reference
    // decoders SKIP it and never reject on it. Setting it (byte9 bit4) on an
    // otherwise-valid core must leave it KEPT.
    let mut core = make_dts_core(512);
    assert_eq!(core_header_drop_reason(&core), None, "baseline decodable");
    core[9] |= 0x10; // set the reserved bit
    assert_eq!(
        core_header_drop_reason(&core),
        None,
        "a set reserved bit must NOT drop a decodable frame"
    );
}

// Real-data fixture (ignored): re-parses a raw.dts stream and writes the emitted AUs back
// out for validation against an external decoder.
#[test]
#[ignore]
fn reparse_real_dts_file() {
    use std::io::Write;
    let inp = std::env::var("DTS_IN").expect("DTS_IN");
    let outp = std::env::var("DTS_OUT").expect("DTS_OUT");
    let bytes = std::fs::read(&inp).expect("read DTS_IN");
    let mut parser = DtsParser::new();
    let mut out = std::io::BufWriter::new(std::fs::File::create(&outp).expect("create DTS_OUT"));
    let mut au_count = 0usize;
    let mut out_bytes = 0usize;
    // 90 kHz PTS advancing per chunk; arbitrary chunking is faithful because
    // the framer resyncs on core sync and buffers across PES boundaries.
    let mut pts: i64 = 90_000;
    const CHUNK: usize = 64 * 1024;
    for chunk in bytes.chunks(CHUNK) {
        let pes = pes_packet(0x1100, Some(pts), chunk.to_vec());
        pts += 2_100; // ~one AU worth; value irrelevant to AU framing/bytes
        for f in parser.parse(&pes) {
            au_count += 1;
            out_bytes += f.data.len();
            out.write_all(&f.data).expect("write AU");
        }
    }
    for f in parser.flush() {
        au_count += 1;
        out_bytes += f.data.len();
        out.write_all(&f.data).expect("write AU");
    }
    out.flush().expect("flush");
    eprintln!(
        "REPARSE in={} bytes -> out={} bytes across {} AUs ({} bytes dropped)",
        bytes.len(),
        out_bytes,
        au_count,
        bytes.len().saturating_sub(out_bytes)
    );
}

// ── Exact-boundary behaviour of the AU framer ────────────────────────────

// `find_sync` scans `0..=len-4`; the `len == 4` boundary (where a split sync lands on its
// last byte) isn't covered elsewhere.
#[test]
fn find_sync_matches_a_buffer_that_is_exactly_the_syncword() {
    assert_eq!(
        find_sync(&DTS_CORE_SYNC, &DTS_CORE_SYNC),
        Some(0),
        "a four-byte buffer that IS the syncword matches at 0"
    );
    let mut five = vec![0x00u8];
    five.extend_from_slice(&DTS_CORE_SYNC);
    assert_eq!(
        find_sync(&five, &DTS_CORE_SYNC),
        Some(1),
        "and the last possible start offset is len - 4"
    );
}

// Exactly CORE_HEADER_MIN_BYTES must be decoded, not deferred — else a false sync sits at
// the front, blocking every later real core.
#[test]
fn a_core_header_of_exactly_the_minimum_length_is_decoded_not_deferred() {
    let mut parser = DtsParser::new();
    let mut d = vec![0u8; CORE_HEADER_MIN_BYTES];
    d[0..4].copy_from_slice(&DTS_CORE_SYNC);
    d[6] = 0x01; // fsize = 16 → core_size 17, below the 96-byte ETSI floor
    assert_eq!(d.len(), 10, "the fixture is exactly at the boundary");
    let out = parser.parse(&make_pes(d, Some(90_000)));
    assert!(out.is_empty(), "a false sync emits nothing");
    assert_eq!(
        parser.acc.len(),
        3,
        "the false sync was decoded, drained and resynced past — leaving only \
             the 3-byte split-sync carry-over"
    );
    assert_ne!(
        find_sync(parser.acc.as_slice(), &DTS_CORE_SYNC),
        Some(0),
        "and the bogus sync is no longer at the front of the buffer"
    );
}

// End-of-stream flush must emit a final AU whose core exactly fills the
// buffer — the ordinary case; rejecting it drops every track's last frame.
#[test]
fn flush_emits_a_core_that_exactly_fills_the_buffer() {
    let mut parser = DtsParser::new();
    let core = make_dts_core(512);
    parser.acc.seed(&core.clone());
    parser.pending_pts = 90_000;
    let out = parser.flush();
    assert_eq!(out.len(), 1, "the final AU is emitted, not dropped");
    assert_eq!(out[0].data, core, "and it is the whole core frame");
    // One byte short is still refused — the bound is not simply absent.
    let mut parser = DtsParser::new();
    parser.acc.seed(&core[..511]);
    parser.pending_pts = 90_000;
    assert!(
        parser.flush().is_empty(),
        "a core one byte short of its declared size is not emitted truncated"
    );
}

// The flush guard is a DISJUNCTION: a buffer not BEGINNING with a core sync is discarded
// regardless of length, or junk could size-decode into a fake AU.
#[test]
fn flush_discards_a_long_buffer_that_does_not_begin_with_a_core_sync() {
    // A well-formed core frame with ONE byte of its syncword corrupted: every
    // other field still decodes, and the decodability gate would pass it, so
    // only the leading-sync test stands between it and the output.
    let mut parser = DtsParser::new();
    let mut broken = make_dts_core(300);
    broken[0] ^= 0xFF; // no longer 0x7FFE8001 at offset 0
    assert_ne!(
        find_sync(&broken, &DTS_CORE_SYNC),
        Some(0),
        "the fixture really has no core sync at the front"
    );
    parser.acc.seed(&broken);
    parser.pending_pts = 90_000;
    assert!(
        parser.flush().is_empty(),
        "a buffer whose front is not a core sync is discarded, not size-decoded"
    );
    assert!(parser.acc.is_empty(), "and the junk is dropped");

    // The other half of the disjunction: a buffer too short to size, whose
    // front IS a core sync, is discarded too.
    let mut parser = DtsParser::new();
    parser.acc.seed(DTS_CORE_SYNC.as_ref());
    parser.pending_pts = 90_000;
    assert!(parser.flush().is_empty(), "a bare sync tail is not an AU");
}

// EXSS_HEADER_MIN_BYTES is the WORST-CASE header length, pinned at both sides of the
// boundary rather than by value.
#[test]
fn exss_frame_size_needs_the_worst_case_header_and_no_more() {
    assert_eq!(
        EXSS_HEADER_MIN_BYTES, 10,
        "4 sync bytes + ceil((8 + 2 + 1 + 12 + 20) / 8)"
    );
    let ext = make_exss(10, None);
    assert_eq!(
        exss_frame_size(&ext),
        Some(10),
        "exactly the minimum is enough to size a substream"
    );
    assert_eq!(
        exss_frame_size(&ext[..9]),
        None,
        "one byte short cannot be sized — the long form's fields are not all in"
    );
    assert_eq!(
        exss_frame_size(&ext[..4]),
        None,
        "the bare sync sizes nothing"
    );
}

// The point of the shared buffer: an AU whose core arrived EARLIER keeps that packet's
// source offset, not the completing packet's.
#[test]
fn an_access_unit_carries_the_source_of_the_packet_its_core_arrived_in() {
    let mut parser = DtsParser::new();
    let core = make_dts_core(512);

    // The core starts here, at byte 1000 of the feed.
    let mut p1 = make_pes(core[..256].to_vec(), Some(90_000));
    p1.source = Some(crate::packetizer::SourcePos::at_byte(1_000));
    assert!(parser.parse(&p1).is_empty(), "partial core held");

    // The rest arrives later, at byte 9_000, together with the next core
    // that closes the unit.
    let mut rest = core[256..].to_vec();
    rest.extend_from_slice(&make_dts_core(512));
    let mut p2 = make_pes(rest, Some(180_000));
    p2.source = Some(crate::packetizer::SourcePos::at_byte(9_000));
    let frames = parser.parse(&p2);

    assert!(!frames.is_empty(), "the completed unit is emitted");
    assert_eq!(
        frames[0].source.map(|s| s.byte),
        Some(1_000),
        "the unit belongs to the packet its FIRST byte came from"
    );
    assert_eq!(
        frames[0].pts_ns,
        pts_to_ns(90_000),
        "and its timestamp comes from that same packet"
    );
}

/// A unit that begins and ends in one packet takes that packet's offset —
/// the ordinary case, which must not regress while fixing the spanning one.
#[test]
fn a_self_contained_access_unit_carries_its_own_packets_source() {
    let mut parser = DtsParser::new();
    let mut data = make_dts_core(512);
    data.extend_from_slice(&make_dts_core(512));
    let mut p = make_pes(data, Some(90_000));
    p.source = Some(crate::packetizer::SourcePos::at_byte(4_242));
    let frames = parser.parse(&p);
    assert!(!frames.is_empty());
    assert_eq!(frames[0].source.map(|s| s.byte), Some(4_242));
}

// --- au_channels: Matroska Channels from the bitstream ---

// MSB-first bit writer for building headers field by field.
#[derive(Default)]
struct Bits {
    data: Vec<u8>,
    bit: usize,
}

impl Bits {
    fn put(&mut self, width: u32, value: u32) -> &mut Self {
        for i in (0..width).rev() {
            if self.bit.is_multiple_of(8) {
                self.data.push(0);
            }
            if (value >> i) & 1 == 1 {
                *self.data.last_mut().unwrap() |= 0x80 >> (self.bit % 8);
            }
            self.bit += 1;
        }
        self
    }
}

// Overwrite `width` bits of `data` starting at bit `at` (MSB-first).
fn set_bits(data: &mut [u8], at: usize, width: u32, value: u32) {
    for i in 0..width as usize {
        let mask = 0x80u8 >> ((at + i) % 8);
        if (value >> (width as usize - 1 - i)) & 1 == 1 {
            data[(at + i) / 8] |= mask;
        } else {
            data[(at + i) / 8] &= !mask;
        }
    }
}

// An EXSS (index `index`) whose first asset declares `total` channels, with every optional
// field the walk skips: timecode, two presentations, mixing metadata, asset type, language
// and info text. Size fields are not read by the walk and stay 0.
fn exss_with_total(index: u32, total: u32) -> Vec<u8> {
    exss_header(index, false, total)
}

// As `exss_with_total`, with a long (`wide`: 12-bit header size, 20-bit sizes) header.
fn exss_header(index: u32, wide: bool, total: u32) -> Vec<u8> {
    let fbits = if wide { 20 } else { 16 };
    let mut b = Bits::default();
    b.put(32, u32::from_be_bytes(DTS_HD_EXT_SYNC))
        .put(8, 0) // user defined
        .put(2, index) // nExtSSIndex
        .put(1, u32::from(wide))
        .put(if wide { 12 } else { 8 }, 0)
        .put(fbits, 0)
        .put(1, 1) // static fields present
        .put(2, 2) // reference clock: 48 kHz
        .put(3, 0) // 512 samples
        .put(1, 1) // timecode present
        .put(32, 0) // timecode
        .put(4, 0)
        .put(3, 1) // two presentations
        .put(3, 1) // two assets
        .put(index + 1, 1) // presentation 0: EXSS 0 active
        .put(index + 1, (1 << (index + 1)) - 1); // presentation 1: every EXSS active
    for _ in 0..(1 + index + 1) {
        b.put(8, 1); // nuActiveAssetMask per active EXSS
    }
    b.put(1, 1) // mixing metadata
        .put(2, 0)
        .put(2, 1) // 8-bit speaker masks
        .put(2, 1) // two mix configurations
        .put(8, 0x0F)
        .put(8, 0xFF)
        .put(fbits, 0) // nuAssetFsize, asset 0
        .put(fbits, 0) // nuAssetFsize, asset 1
        .put(9, 0) // descriptor size
        .put(3, 0) // asset index
        .put(1, 1) // asset type
        .put(4, 0)
        .put(1, 1) // language "eng"
        .put(24, 0x656E67)
        .put(1, 1) // two bytes of info text
        .put(10, 1)
        .put(16, 0)
        .put(5, 23) // 24-bit
        .put(4, 13) // max sample rate code
        .put(8, total - 1);
    b.data
}

/// A DTS access unit: a 96-byte core frame with the given `AMODE`, `LFF` and XCh flag,
/// followed by an EXSS declaring `exss_total` channels when given.
pub(crate) fn dts_au(amode: u32, lff: u32, xch: bool, exss_total: Option<u32>) -> Vec<u8> {
    let mut au = make_dts_core(96);
    let header = SYNCWORD_BYTES * 8;
    set_bits(&mut au, header + 28, 6, amode);
    set_bits(&mut au, header + 48, 3, DTS_EXT_AUDIO_XCH);
    set_bits(&mut au, header + 51, 1, u32::from(xch));
    set_bits(&mut au, header + 53, 2, lff);
    if let Some(total) = exss_total {
        au.extend(exss_with_total(0, total));
    }
    au
}

// An access unit from real headers (public DTS-HD test streams): the core header zero-padded to
// its declared size, then the start of the extension substream (empty when there is none).
fn au_from_headers(core: &str, exss: &str) -> Vec<u8> {
    let hex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };
    let mut au = hex(core);
    au.resize(dts_core_frame_size(&au), 0);
    au.extend(hex(exss));
    au
}

#[test]
fn au_channels_counts_core_amode_lfe_and_xch() {
    assert_eq!(au_channels(&dts_au(9, 1, false, None)), Some(6)); // 5.1
    assert_eq!(au_channels(&dts_au(2, 0, false, None)), Some(2)); // 2.0
    assert_eq!(au_channels(&dts_au(0, 0, false, None)), Some(1)); // mono
    assert_eq!(au_channels(&dts_au(9, 2, true, None)), Some(7)); // DTS-ES 6.1
    assert_eq!(au_channels(&dts_au(15, 1, false, None)), Some(9)); // 8 + LFE
    // XCh is EXT_AUDIO_ID 0 only when the extension flag is set; X96 (2) adds nothing.
    let mut x96 = dts_au(9, 1, true, None);
    set_bits(&mut x96, SYNCWORD_BYTES * 8 + 48, 3, 2);
    assert_eq!(au_channels(&x96), Some(6));
    assert_eq!(
        au_channels(&dts_au(9, DTS_LFE_FLAG_INVALID, false, None)),
        None
    );
    assert_eq!(au_channels(&dts_au(16, 1, false, None)), None); // reserved AMODE
    assert_eq!(au_channels(&[0u8; 16]), None);
    assert_eq!(au_channels(&DTS_CORE_SYNC), None);
}

#[test]
fn au_channels_prefers_the_exss_total_over_the_core() {
    // DTS-HD MA 7.1 carries a 5.1 core; the extension substream has the full count.
    assert_eq!(au_channels(&dts_au(9, 1, false, Some(8))), Some(8));
    // An access unit without a core (DTS Express), and a non-zero EXSS index whose masks
    // are wider.
    assert_eq!(au_channels(&exss_with_total(0, 2)), Some(2));
    assert_eq!(au_channels(&exss_with_total(2, 8)), Some(8));
}

#[test]
fn au_channels_uses_the_core_when_the_exss_has_no_static_fields() {
    let mut au = dts_au(9, 1, false, Some(8));
    // bStaticFieldsPresent: after sync (32), user bits (8), index (2), size type (1) and the
    // short header/frame sizes (8 + 16).
    set_bits(&mut au, 96 * 8 + 67, 1, 0);
    assert_eq!(au_channels(&au), Some(6));
    // A truncated EXSS header also falls back to the core.
    let mut cut = dts_au(9, 1, false, Some(8));
    cut.truncate(96 + 12);
    assert_eq!(au_channels(&cut), Some(6));
}

#[test]
fn au_channels_reads_real_dts_hd_and_dts_es_headers() {
    // xll_71_24_48_768_0: DTS-HD MA 7.1 over a 5.1 core.
    let ma71 = au_from_headers(
        "7ffe8001fc3c3ff275e0053b80098c63",
        "645820250003e00e7800808014c1c05f01ee84b0040200a7000000002000719d41a2954700c35311",
    );
    assert_eq!(au_channels(&ma71), Some(8));
    // xll_51_24_48_768: DTS-HD MA 5.1.
    let ma51 = au_from_headers(
        "7ffe8001fc3c3ff275e2053b80098c63",
        "645820250003e00af80080800dc1a05f0169e0080400de00000000200000519f41a2954700c2ee03",
    );
    assert_eq!(au_channels(&ma51), Some(6));
    // xch_61_24_48_768: DTS-ES 6.1, a 5.1 core plus an XCh rear centre, no EXSS.
    let es61 = au_from_headers("7ffe8001fc3c3ff275e0153b40098c63", "");
    assert_eq!(au_channels(&es61), Some(7));
}

// A long EXSS header widens the header-size and every size field the walk skips.
#[test]
fn au_channels_walks_a_long_exss_header() {
    assert_eq!(au_channels(&exss_header(0, true, 8)), Some(8));
    assert_eq!(au_channels(&exss_header(1, true, 6)), Some(6));
}

// nuTotalNumChs + 1 of 256 fits no Channels byte: the core count stands, else nothing.
#[test]
fn au_channels_rejects_an_exss_total_past_255() {
    assert_eq!(au_channels(&exss_with_total(0, 255)), Some(255));
    assert_eq!(au_channels(&exss_with_total(0, 256)), None);
    let mut au = dts_au(9, 1, false, None);
    au.extend(exss_with_total(0, 256));
    assert_eq!(au_channels(&au), Some(6));
}

#[test]
fn au_channels_of_an_exss_alone_without_static_fields_is_none() {
    let mut exss = exss_with_total(0, 8);
    set_bits(&mut exss, 67, 1, 0);
    assert_eq!(au_channels(&exss), None);
    // Too short to hold a header at all.
    assert_eq!(au_channels(&DTS_HD_EXT_SYNC), None);
}

// A core followed by bytes without the EXSS sync word keeps the core count, even when the
// rest would parse as an EXSS header.
#[test]
fn au_channels_ignores_trailing_bytes_that_are_no_exss() {
    let mut au = dts_au(2, 0, false, None);
    let mut fake = exss_with_total(0, 8);
    fake[..4].copy_from_slice(&[0x12, 0x34, 0x56, 0x78]);
    au.extend(fake);
    assert_eq!(au_channels(&au), Some(2));
}

// A core whose size is not a multiple of 4 may be padded up to an aligned EXSS.
#[test]
fn au_channels_finds_an_exss_after_core_padding() {
    let mut au = make_dts_core(94);
    let header = SYNCWORD_BYTES * 8;
    set_bits(&mut au, header + 28, 6, 9);
    set_bits(&mut au, header + 53, 2, 1);
    au.extend([0, 0]);
    au.extend(exss_with_total(0, 8));
    assert_eq!(au_channels(&au), Some(8));
}

// Packs `(value, width)` fields MSB-first after an EXSS sync, zero-padded to `len` bytes.
fn exss_bits(fields: &[(u32, u32)], len: usize) -> Vec<u8> {
    let mut bits = Vec::new();
    for &(v, w) in fields {
        for i in (0..w).rev() {
            bits.push((v >> i) & 1 == 1);
        }
    }
    let mut out = DTS_HD_EXT_SYNC.to_vec();
    for c in bits.chunks(8) {
        let mut b = 0u8;
        for (i, &bit) in c.iter().enumerate() {
            b |= u8::from(bit) << (7 - i);
        }
        out.push(b);
    }
    out.resize(len, 0);
    out
}

#[test]
fn drop_reason_labels_are_the_logged_names() {
    for (r, s) in [
        (DropReason::DeficitSamples, "deficit-samples"),
        (DropReason::PcmBlocks, "pcm-blocks"),
        (DropReason::FrameSize, "frame-size"),
        (DropReason::Amode, "audio-mode"),
        (DropReason::SampleRate, "sample-rate"),
        (DropReason::LfeFlag, "lfe-flag"),
        (DropReason::PcmRes, "pcm-resolution"),
        (DropReason::TrackPoisoned, "track-poisoned"),
    ] {
        assert_eq!(r.as_str(), s);
    }
}

#[test]
fn exss_frame_size_needs_the_long_form_header_bytes_buffered() {
    // Short form: user 8, index 2, type 0, header size 8, fsize-1 16 (= 999).
    let short = [(0, 8), (0, 2), (0, 1), (0x55, 8), (999, 16)];
    assert_eq!(EXSS_HEADER_MIN_BYTES, 10);
    assert_eq!(exss_frame_size(&exss_bits(&short, 9)), None);
    assert_eq!(exss_frame_size(&exss_bits(&short, 10)), Some(1000));
    // Long form: header size 12, fsize-1 20 (= 70_000).
    let long = [(0, 8), (0, 2), (1, 1), (0x123, 12), (70_000, 20)];
    assert_eq!(exss_frame_size(&exss_bits(&long, 10)), Some(70_001));
}

#[test]
fn exss_timing_reads_rate_code_and_duration_code() {
    let t = |hdr_long: bool, rc: u32, dc: u32| {
        let (hb, fb) = if hdr_long { (12, 20) } else { (8, 16) };
        let f = [
            (0, 8),
            (0, 2),
            (u32::from(hdr_long), 1),
            (0, hb),
            (0, fb),
            (1, 1),
            (rc, 2),
            (dc, 3),
        ];
        exss_timing(&exss_bits(&f, 16))
    };
    assert_eq!(t(false, 0, 0), Some((512, 32_000)));
    assert_eq!(t(false, 1, 1), Some((1024, 44_100)));
    assert_eq!(t(false, 2, 7), Some((4096, 48_000)));
    assert_eq!(t(true, 0, 3), Some((2048, 32_000)));
    // No static fields: no timing.
    let none = [
        (0, 8),
        (0, 2),
        (0, 1),
        (0, 8),
        (0, 16),
        (0, 1),
        (0, 2),
        (0, 3),
    ];
    assert_eq!(exss_timing(&exss_bits(&none, 16)), None);
}

// A unit that is complete when packets are lost after it is still emitted.
#[test]
fn a_complete_unit_before_a_gap_is_emitted() {
    let mut parser = DtsParser::new();
    let mut first = make_dts_core(512);
    first.extend_from_slice(&make_exss(64, None));
    assert!(parser.parse(&make_pes(first, Some(90_000))).is_empty());
    let gap = Packet {
        discontinuity: true,
        ..make_pes(make_dts_core(512), Some(180_000))
    };
    let f = parser.parse(&gap);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), 576);
    assert_eq!(f[0].pts_ns, pts_to_ns(90_000));
    let tail = parser.flush();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].pts_ns, pts_to_ns(180_000));
}

#[test]
fn a_damaged_extension_size_does_not_swallow_later_cores() {
    let stream = |ext: &[u8], cores: usize| {
        let mut data = make_dts_core(512);
        data.extend_from_slice(ext);
        for _ in 0..cores {
            data.extend_from_slice(&make_dts_core(512));
        }
        data
    };
    let huge = long_form_exss(900_000, None);
    let wrong = make_exss(40_000, None);
    for (case, data, want) in [
        ("over the cap", stream(&huge[..200], 4), 5),
        ("past many cores", stream(&wrong[..200], 100), 101),
        ("never reached", stream(&wrong[..200], 10), 11),
        ("no later core", stream(&huge[..70_000], 0), 1),
    ] {
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(data, Some(90_000)));
        frames.extend(parser.flush());
        assert_eq!(frames.len(), want, "{case}");
        assert!(frames.iter().all(|f| f.data.len() == 512), "{case}");
    }
}

#[test]
fn a_stripped_extension_is_reported() {
    let warned = |data: Vec<u8>| {
        let (_, events) = crate::testlog::capture(|| {
            let mut parser = DtsParser::new();
            parser.parse(&make_pes(data, Some(90_000)));
            parser.flush();
        });
        events.iter().any(|e| {
            e.level == tracing::Level::WARN
                && e.target == "mux"
                && e.message().contains("lossy core")
        })
    };
    let mut damaged = make_dts_core(512);
    damaged.extend_from_slice(&[0xAB; 300]);
    damaged.extend_from_slice(&make_dts_core(512));
    assert!(warned(damaged));
    // Alignment padding is not a lost extension.
    let mut padded = make_dts_core(2013);
    padded.extend_from_slice(&[0; 3]);
    padded.extend_from_slice(&make_dts_core(512));
    assert!(!warned(padded));
}

// Work bound: resyncing through data with no core must not rescan the whole buffer per step.
#[test]
fn resync_without_a_core_is_linear() {
    let bogus = [0x64, 0x58, 0x20, 0x25, 0, 0, 0, 0, 0, 0].repeat(2000);
    let express = make_exss(64, None).repeat(500);
    for (data, want) in [(bogus, 0), (express, 500)] {
        let len = data.len();
        let mut parser = DtsParser::new();
        SCANNED.with(|c| c.set(0));
        let frames = parser.parse(&make_pes(data, Some(90_000)));
        let scanned = SCANNED.with(|c| c.get());
        assert_eq!(frames.len(), want);
        assert!(scanned <= 4 * len, "{scanned} bytes searched for {len} fed");
    }
}

// Work bound: units whose extensions all lead into one long chain of headers must not each
// walk that chain to its end.
#[test]
fn a_chain_of_extension_headers_is_not_walked_once_per_unit() {
    const CELLS: usize = 100;
    let mut data = Vec::new();
    for i in 0..CELLS {
        data.extend_from_slice(&make_dts_core(96));
        // Declared to end where the chain of headers begins.
        let sz = (CELLS - i) * 108 - 96;
        data.extend_from_slice(&make_exss(sz, None)[..12]);
    }
    data.extend_from_slice(&make_exss(12, None).repeat(1000));
    data.extend_from_slice(&[0xAB; 4]);
    let len = data.len();
    let mut parser = DtsParser::new();
    HEADER_HOPS.with(|c| c.set(0));
    let frames = parser.parse(&make_pes(data, Some(90_000)));
    let hops = HEADER_HOPS.with(|c| c.get());
    assert_eq!(frames.len(), CELLS - 1);
    assert!(frames.iter().all(|f| f.data.len() == 96));
    assert!(hops <= len, "{hops} headers walked for {len} bytes fed");
}

// A forced end past the cap must not take the first bytes of the next core with it.
#[test]
fn a_core_split_behind_an_oversized_extension_survives() {
    let core = make_dts_core(512);
    let mut first = core.clone();
    first.extend_from_slice(&make_exss(65536, None)[..65_020]);
    first.extend_from_slice(&core[..5]);
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(first, Some(90_000)));
    frames.extend(parser.parse(&make_pes(core[5..].to_vec(), Some(93_000))));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].data, core);
    assert_eq!(frames[1].data, core);
}

// Writes FSIZE for a core of `n` bytes, as `make_dts_core` does.
fn declare(core: &mut [u8], n: usize) {
    let fsize = n - 1;
    core[5] = (core[5] & 0xFC) | ((fsize >> 12) & 0x03) as u8;
    core[6] = ((fsize >> 4) & 0xFF) as u8;
    core[7] = (core[7] & 0x0F) | (((fsize & 0x0F) << 4) as u8);
}

fn core_declaring(n: usize) -> Vec<u8> {
    let mut core = make_dts_core(1006);
    declare(&mut core, n);
    core
}

fn lost_sync_core() -> Vec<u8> {
    let mut core = make_dts_core(1006);
    core[..4].fill(0);
    core
}

fn assert_slots(frames: &[AccessUnit], slots: &[i64]) {
    let lens: Vec<usize> = frames.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, vec![1006; slots.len()]);
    let pts: Vec<i64> = frames.iter().map(|f| f.pts_ns).collect();
    let want: Vec<i64> = slots
        .iter()
        .map(|k| pts_to_ns(90_000) + k * DTS_CORE_DUR_NS)
        .collect();
    assert_eq!(pts, want);
}

#[test]
fn a_core_with_a_false_size_gives_way_to_the_ones_inside_it() {
    let core = make_dts_core(1006);
    let data = [core.repeat(2), core_declaring(5102), core.repeat(6)].concat();
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert_slots(&frames, &[0, 1, 3, 4, 5, 6, 7, 8]);
    assert_eq!(parser.dropped_frames(), 1);
    assert_eq!(parser.dropped_duration_ns(), DTS_CORE_DUR_NS as u64);
}

#[test]
fn a_false_core_size_at_the_end_keeps_the_cores_behind_it() {
    let core = make_dts_core(1006);
    let data = [core.repeat(2), core_declaring(5102), core.repeat(2)].concat();
    for gap in [false, true] {
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(data.clone(), Some(90_000)));
        frames.extend(if gap {
            let mut pes = make_pes(Vec::new(), None);
            pes.discontinuity = true;
            parser.parse(&pes)
        } else {
            parser.flush()
        });
        assert_slots(&frames, &[0, 1, 3, 4]);
        assert_eq!(parser.dropped_frames(), 1, "gap: {gap}");
    }
}

#[test]
fn a_core_with_a_lost_sync_is_counted() {
    let core = make_dts_core(1006);
    for bad in [lost_sync_core(), core_declaring(17)] {
        let data = [core.repeat(2), bad, core.repeat(2)].concat();
        let ((frames, dropped), events) = crate::testlog::capture(|| {
            let mut parser = DtsParser::new();
            let mut frames = parser.parse(&make_pes(data, Some(90_000)));
            frames.extend(parser.flush());
            (frames, parser.dropped_frames())
        });
        assert_slots(&frames, &[0, 1, 3, 4]);
        assert_eq!(dropped, 1);
        assert!(!events.iter().any(|e| e.message().contains("lossy core")));
    }
}

#[test]
fn a_lost_core_that_is_also_short_is_counted() {
    let core = make_dts_core(1006);
    let data = [
        core.repeat(2),
        lost_sync_core()[..900].to_vec(),
        core.repeat(2),
    ]
    .concat();
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert_slots(&frames, &[0, 1, 3, 4]);
    assert_eq!(parser.dropped_frames(), 1);
}

#[test]
fn a_lost_core_keeps_its_own_pes_timestamp() {
    let core = make_dts_core(1006);
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(core.repeat(2), Some(90_000)));
    let second = [lost_sync_core(), core.repeat(2)].concat();
    frames.extend(parser.parse(&make_pes(second, Some(180_000))));
    frames.extend(parser.flush());
    let pts: Vec<i64> = frames.iter().map(|f| f.pts_ns).collect();
    let (a, b, d) = (pts_to_ns(90_000), pts_to_ns(180_000), DTS_CORE_DUR_NS);
    assert_eq!(pts, [a, a + d, b + d, b + 2 * d]);
}

#[test]
fn damaged_cores_at_the_end_are_counted() {
    let data = [make_dts_core(1006).repeat(2), lost_sync_core().repeat(3)].concat();
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert_slots(&frames, &[0, 1]);
    assert_eq!(parser.dropped_frames(), 3);
}

// Cores padded to four bytes vouch for their size: a sync inside one is payload.
#[test]
fn a_padded_core_is_not_searched() {
    let core = make_dts_core(2013);
    let mut with_sync = core.clone();
    with_sync[500..516].copy_from_slice(&make_dts_core(1006)[..16]);
    let cores = [&core, &with_sync, &core, &core];
    let data: Vec<u8> = cores
        .iter()
        .flat_map(|c| c.iter().copied().chain([0; 3]))
        .collect();
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    let got: Vec<&[u8]> = frames.iter().map(|f| &f.data[..]).collect();
    assert_eq!(got, cores.map(|c| &c[..]));
    assert_eq!(parser.dropped_frames(), 0);
}

// Work bound: waiting for the next core must not search the whole wait again for each packet.
#[test]
fn waiting_for_the_next_core_is_linear() {
    let data = [make_dts_core(96), vec![0x11; 60_000]].concat();
    let fed = data.len();
    let mut parser = DtsParser::new();
    SCANNED.with(|c| c.set(0));
    let mut frames = Vec::new();
    for (i, chunk) in data.chunks(64).enumerate() {
        let pts = (i == 0).then_some(90_000);
        frames.extend(parser.parse(&make_pes(chunk.to_vec(), pts)));
    }
    frames.extend(parser.flush());
    let scanned = SCANNED.with(|c| c.get());
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data.len(), 96);
    assert!(scanned <= 8 * fed, "{scanned} bytes searched for {fed} fed");
}

// The block count of a header that fails its check does not time anything.
#[test]
fn a_damaged_block_count_does_not_move_the_cores_after_it() {
    let core = make_dts_core(1006);
    for mut bad in [make_dts_core(1006), core_declaring(5102)] {
        bad[5] = (62 << 2) | (bad[5] & 3);
        let data = [core.repeat(2), bad, core.repeat(2)].concat();
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(data, Some(90_000)));
        frames.extend(parser.flush());
        assert_slots(&frames, &[0, 1, 3, 4]);
        assert_eq!(parser.dropped_frames(), 1);
        assert_eq!(parser.dropped_duration_ns(), DTS_CORE_DUR_NS as u64);
    }
}

#[test]
fn a_core_that_declares_too_few_bytes_is_one_lost_core() {
    let core = make_dts_core(1006);
    let mut bad = core_declaring(501);
    bad[501..].fill(0xA5);
    let cases: [(Vec<u8>, &[i64]); 2] = [
        (
            [core.repeat(2), bad.clone(), core.repeat(2)].concat(),
            &[0, 1, 3, 4],
        ),
        ([core.repeat(2), bad].concat(), &[0, 1]),
    ];
    for (data, slots) in cases {
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(data, Some(90_000)));
        frames.extend(parser.flush());
        assert_slots(&frames, slots);
        assert_eq!(parser.dropped_frames(), 1);
    }
}

#[test]
fn a_track_with_no_valid_core_is_reported() {
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(vec![0x55; 20_000], Some(90_000)));
    frames.extend(parser.flush());
    assert!(frames.is_empty());
    assert_eq!(parser.dropped_frames(), 1);
}

#[test]
fn a_pts_less_pes_continues_from_the_newest_timestamp() {
    let core = make_dts_core(512);
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(core[..300].to_vec(), Some(90_000)));
    let second = [&core[300..], &core[..8]].concat();
    frames.extend(parser.parse(&make_pes(second, Some(99_000))));
    let third = [&core[8..], &core, &core].concat();
    frames.extend(parser.parse(&make_pes(third, None)));
    frames.extend(parser.flush());
    let pts: Vec<i64> = frames.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts.len(), 4);
    assert_eq!(pts[2], pts_to_ns(99_000) + DTS_CORE_DUR_NS);
    assert!(pts.windows(2).all(|w| w[0] < w[1]), "{pts:?}");
}

#[test]
fn bytes_over_the_buffer_limit_are_reported() {
    use super::super::pesbuf::MAX_BUFFERED_BYTES;
    let (_, events) = crate::testlog::capture(|| {
        let mut parser = DtsParser::new();
        let data = vec![0xAB; MAX_BUFFERED_BYTES + 1000];
        parser.parse(&make_pes(data, Some(90_000)));
    });
    assert!(
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.message().contains("buffer limit"))
    );
}

#[test]
fn a_cut_last_dts_express_frame_is_reported() {
    let frame = make_exss(64, None);
    let mut data = [&frame[..], &frame, &frame].concat();
    data.extend_from_slice(&frame[..40]);
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 3);
    assert_eq!(parser.dropped_frames(), 1);
}

#[test]
fn discarded_leading_extensions_are_reported() {
    let (_, events) = crate::testlog::capture(|| {
        let mut parser = DtsParser::new();
        let exss = make_exss(16_000, None);
        let packet = [&exss[..], &exss, &[0xEE; 8]].concat();
        for i in 0..3 {
            parser.parse(&make_pes(packet.clone(), Some(90_000 + i * 900)));
        }
        let cores = [make_dts_core(512), make_dts_core(512)].concat();
        parser.parse(&make_pes(cores, Some(99_000)));
        parser.flush();
    });
    assert!(events.iter().any(|e| {
        e.level == tracing::Level::WARN && e.message().contains("outside any access unit")
    }));
}

// An empty packet that only says a gap came.
fn gap_pes() -> Packet {
    Packet {
        discontinuity: true,
        ..make_pes(Vec::new(), None)
    }
}

#[test]
fn a_damaged_extension_before_the_end_is_counted() {
    let core = make_dts_core(512);
    let cut_ext = &make_exss(40_000, None)[..200];
    for gap in [false, true] {
        let run = |data: Vec<u8>| {
            let mut parser = DtsParser::new();
            let mut frames = parser.parse(&make_pes(data, Some(90_000)));
            if gap {
                frames.extend(parser.parse(&gap_pes()));
            } else {
                frames.extend(parser.flush());
            }
            (frames.len(), parser.lost_units())
        };
        let mut data = [&core[..], cut_ext].concat();
        for _ in 0..10 {
            data.extend_from_slice(&core);
        }
        assert_eq!(run(data), (11, 1), "gap {gap}");
        // Control: the end or the gap itself cut the extension.
        assert_eq!(run([&core[..], cut_ext].concat()), (1, 0), "gap {gap}");
    }
}

// `before` good DTS Express frames, one declaring 60 000 bytes in 256, then `behind` more.
fn express_with_false_size(behind: usize) -> Vec<u8> {
    let good = make_exss(256, None);
    let mut data = good.repeat(3);
    data.extend_from_slice(&make_exss(60_000, None)[..256]);
    data.extend(good.repeat(behind));
    data
}

#[test]
fn a_dts_express_frame_with_a_false_size_gives_way_to_the_ones_inside_it() {
    let mut parser = DtsParser::new();
    let mut frames = parser.parse(&make_pes(express_with_false_size(300), Some(90_000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 303);
    assert!(frames.iter().all(|f| f.data.len() == 256));
    let step = frames[3].pts_ns - frames[0].pts_ns;
    assert!((step - 4 * DTS_CORE_DUR_NS).abs() <= 4, "{step}");
    assert_eq!(parser.lost_units(), 1);
}

#[test]
fn a_false_dts_express_size_near_the_end_keeps_the_frames_behind_it() {
    for gap in [false, true] {
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(express_with_false_size(195), Some(90_000)));
        if gap {
            frames.extend(parser.parse(&gap_pes()));
        } else {
            frames.extend(parser.flush());
        }
        assert_eq!(frames.len(), 198, "gap {gap}");
        assert_eq!(parser.lost_units(), 1, "gap {gap}");
    }
}

#[test]
fn a_damaged_core_on_an_extended_track_is_not_glued_to_the_unit_before() {
    let unit = [make_dts_core(512), make_exss(64, None)].concat();
    let mut bad = unit.clone();
    declare(&mut bad, 17);
    let run = |data: Vec<u8>| {
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(data, Some(90_000)));
        frames.extend(parser.flush());
        (frames, parser.lost_units())
    };
    let (frames, lost) = run([&unit[..], &bad, &unit, &unit].concat());
    let lens: Vec<usize> = frames.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [576, 576, 576]);
    assert_eq!(lost, 1);
    let slots: Vec<i64> = frames
        .iter()
        .map(|f| f.pts_ns - pts_to_ns(90_000))
        .collect();
    assert_eq!(slots, [0, 2 * DTS_CORE_DUR_NS, 3 * DTS_CORE_DUR_NS]);

    let (frames, lost) = run([&unit[..], &bad].concat());
    let lens: Vec<usize> = frames.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [576]);
    assert_eq!(lost, 1);
}

#[test]
fn a_long_damaged_run_on_a_core_only_track_is_counted() {
    let core = make_dts_core(2012);
    // `before` cores, 120 000 bytes of junk in packets of 2000 (the first one flagged as
    // following a gap when `gap`), then two cores.
    let run = |before: usize, gap: bool| {
        let mut parser = DtsParser::new();
        let mut frames = Vec::new();
        if before > 0 {
            frames.extend(parser.parse(&make_pes(core.repeat(before), Some(90_000))));
        }
        for i in 0..60 {
            let mut pes = make_pes(vec![0x11; 2000], None);
            pes.discontinuity = gap && i == 0;
            frames.extend(parser.parse(&pes));
        }
        frames.extend(parser.parse(&make_pes(core.repeat(2), None)));
        frames.extend(parser.flush());
        (frames.len(), parser.lost_units())
    };
    let (frames, lost) = run(3, false);
    assert_eq!(frames, 5);
    assert!(lost >= 57, "{lost} lost");
    assert_eq!(
        run(0, false).1,
        0,
        "nothing measures it before the first core"
    );
    assert_eq!(run(3, true).1, 0, "behind a gap it is the fragment left");
}

// One PES of tiny access units cannot make one call return an unbounded number of frames.
#[test]
fn one_packet_cannot_make_unbounded_frames() {
    let run = |units: usize| {
        let mut parser = DtsParser::new();
        let data = make_exss(16, None).repeat(units);
        let parsed = parser.parse(&make_pes(data, Some(0))).len();
        let flushed = parser.flush().len();
        (parsed, flushed, parser.lost_units())
    };
    assert_eq!(run(70_000), (65_536, 4_464, 0));
    assert_eq!(run(200_000), (65_536, 65_536, 1));
}

// What the buffer limit evicts is lost, in units of the track's core size.
#[test]
fn bytes_over_the_buffer_limit_are_counted() {
    let core = make_dts_core(1024);
    let mut parser = DtsParser::new();
    parser.parse(&make_pes(core.repeat(4), Some(0)));
    parser.parse(&make_pes(core.repeat(17 * 1024), Some(90_000)));
    assert!(parser.lost_units() >= 1024, "{}", parser.lost_units());
}

// When one packet overflows the buffer its own front goes, so the first unit left is later
// than the packet's time by the units lost. A packet without a time keeps the running one.
#[test]
fn units_evicted_from_a_packet_move_its_time() {
    let core = make_dts_core(1024);
    for (extra, lost) in [(0, 1024), (100, 1025)] {
        let mut parser = DtsParser::new();
        parser.parse(&make_pes(core.repeat(4), Some(0)));
        let mut data = core.repeat(17 * 1024);
        data.resize(data.len() + extra, 0);
        let frames = parser.parse(&make_pes(data, Some(90_000)));
        let dur = frames[0].duration_ns.unwrap() as i64;
        assert_eq!(frames[0].pts_ns, 1_000_000_000 + lost * dur, "{extra}");
    }
    // The packet starts inside a core: its time is that of the next one.
    let mut parser = DtsParser::new();
    parser.parse(&make_pes(
        [&core.repeat(4)[..], &core[..500]].concat(),
        Some(0),
    ));
    let data = [&core[500..], &core.repeat(17 * 1024)].concat();
    let frames = parser.parse(&make_pes(data, Some(90_000)));
    let dur = frames[0].duration_ns.unwrap() as i64;
    assert_eq!(frames[0].pts_ns, 1_000_000_000 + 1024 * dur);
    let mut parser = DtsParser::new();
    let a = parser.parse(&make_pes(core.repeat(4096), Some(0)));
    let b = parser.parse(&make_pes(core.repeat(17 * 1024), None));
    assert!(b[0].pts_ns > a.last().unwrap().pts_ns);
}

// The last unit of a stream walks no more extension headers than any other.
#[test]
fn a_final_unit_with_a_long_extension_chain_keeps_its_core() {
    for (extensions, want) in [(20, 512), (4, 512 + 256)] {
        let mut data = make_dts_core(512);
        data.extend_from_slice(&make_exss(64, None).repeat(extensions));
        let mut parser = DtsParser::new();
        let mut frames = parser.parse(&make_pes(data, Some(90_000)));
        frames.extend(parser.flush());
        assert_eq!(frames[0].data.len(), want, "{extensions} extensions");
    }
}

// Units land in the caller's list whole, in order and behind what it already holds; one with a
// damaged header is left out and the time of the others stays.
#[test]
fn units_are_added_to_the_callers_list_byte_for_byte() {
    let core = |mark: u8| {
        let mut c = make_dts_core(512);
        c[100] = mark;
        c
    };
    let extended = [core(1), make_exss(64, None)].concat();
    let mut damaged = core(2);
    damaged[4] = 0x80; // a normal frame whose deficit is not 32
    let mut parser = DtsParser::new();
    let mut out = Vec::new();
    for (i, unit) in [&extended, &damaged, &core(3), &core(4)]
        .into_iter()
        .enumerate()
    {
        let mut pes = make_pes(unit.clone(), Some(90_000 + 960 * i as i64));
        pes.discontinuity = i == 3;
        parser.parse_into(pes, &mut out);
    }
    parser.flush_into(&mut out);
    let got: Vec<&[u8]> = out.iter().map(|f| &f.data[..]).collect();
    assert_eq!(got, [extended, core(3), core(4)]);
    let times: Vec<i64> = out.iter().map(|f| f.pts_ns).collect();
    assert_eq!(times, [90_000, 91_920, 92_880].map(pts_to_ns));
    assert_eq!(parser.dropped_frames(), 1);
}
