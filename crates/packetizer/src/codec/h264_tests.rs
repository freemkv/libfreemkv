use super::*;
use crate::Packet;
use crate::test_util::pes_packet;

fn make_pes(data: Vec<u8>, pts: Option<i64>) -> Packet {
    pes_packet(0x1011, pts, data)
}

// A non-IDR intra access unit must be flagged a keyframe so the B1 resync gate can disarm
// on a BD open-GOP tail.
#[test]
fn open_gop_intra_access_unit_is_a_keyframe() {
    // Annex B AU: one non-IDR coded slice (NAL type 1, nal_ref_idc 3 -> 0x61)
    // whose header decodes first_mb_in_slice=0 (ue="1"), slice_type=7 (I,
    // ue="0001000"); packed into one byte: "1"+"0001000" = 0x88.
    let au = vec![0x00, 0x00, 0x01, 0x61, 0x88, 0x00];
    let mut parser = H264Parser::new();
    let frames = parser.parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1, "one PES access unit → one frame");
    assert_eq!(
        frames[0].coding.map(|c| c.coding_type()),
        Some(CodingType::I),
        "the slice header measures an I picture",
    );
    assert!(
        frames[0].keyframe,
        "an open-GOP intra access unit is a resync-safe keyframe even without an IDR",
    );
}

/// A parser that has emitted an IDR at PTS 0, so an inter picture after it decodes.
fn primed() -> H264Parser {
    let mut p = H264Parser::new();
    let idr = p.parse(&make_pes(vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00], Some(0)));
    assert!(idr[0].keyframe);
    p
}

// --- Pictures a decoder cannot reconstruct from the stream's own data ---

/// One non-IDR picture AU: `hdr` = NAL header byte, `body` = slice-header byte
/// (0x88 I, 0x98 P, 0x9C B), at `frame` 24 fps frame periods (90 kHz).
fn pic_au(hdr: u8, body: u8, frame: i64) -> Packet {
    make_pes(vec![0x00, 0x00, 0x01, hdr, body, 0x00], Some(frame * 3750))
}

/// An open GOP in decode order `I3 B1 B2 P6 B4 B5` (display frame numbers),
/// offset by `base` frames. B1/B2 precede the I in display order: leading
/// pictures predicted from the anchor BEFORE this GOP.
fn open_gop(base: i64) -> Vec<Packet> {
    vec![
        pic_au(0x61, 0x88, base + 3),
        pic_au(0x01, 0x9C, base + 1),
        pic_au(0x01, 0x9C, base + 2),
        pic_au(0x41, 0x98, base + 6),
        pic_au(0x01, 0x9C, base + 4),
        pic_au(0x01, 0x9C, base + 5),
    ]
}

/// Emitted frames' display frame numbers.
fn frame_nos(frames: &[AccessUnit]) -> Vec<i64> {
    frames
        .iter()
        .map(|f| (f.pts_ns * 24 + 500_000_000) / 1_000_000_000)
        .collect()
}

#[test]
fn an_open_gop_at_the_stream_start_drops_its_leading_b_pictures() {
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = open_gop(0).iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(
        frame_nos(&f),
        [3, 6, 4, 5],
        "B1/B2 reference a picture the output does not hold"
    );
}

#[test]
fn a_join_onto_an_open_gop_drops_its_leading_b_pictures() {
    // Clip 1 ends on a complete open GOP; clip 2's PTS restarts far away, so
    // its leading B1/B2 reference a picture of the clip the playlist skipped.
    let mut p = H264Parser::new();
    let mut pes = vec![make_pes(vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00], Some(0))];
    pes.extend(open_gop(0).into_iter().skip(3));
    pes.extend(open_gop(10_000));
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(
        frame_nos(&f)[4..],
        [10_003, 10_006, 10_004, 10_005],
        "clip 2's leading Bs reference clip 1's tail, not their own source"
    );
}

#[test]
fn pictures_before_the_first_random_access_picture_are_dropped() {
    let mut p = H264Parser::new();
    let mut pes = vec![pic_au(0x41, 0x98, 0), pic_au(0x01, 0x9C, 1)];
    pes.push(make_pes(
        vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00],
        Some(2 * 3750),
    ));
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert!(f[0].keyframe, "the first emitted picture is the IDR");
}

#[test]
fn a_gap_resync_onto_an_open_gop_emits_no_leading_b_pictures() {
    // IDR, then a P that follows lost data (and the B predicted from it), then
    // an open GOP continuing the same clock: its B1/B2 reference the dropped P.
    let mut p = H264Parser::new();
    let mut pes = vec![make_pes(
        vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00],
        Some(7 * 3750),
    )];
    let mut lost = pic_au(0x41, 0x98, 9);
    lost.discontinuity = true;
    pes.push(lost);
    pes.push(pic_au(0x01, 0x9C, 8));
    pes.extend(open_gop(10));
    let mut gate = crate::resync::ResyncGate::new();
    let f: Vec<AccessUnit> = pes
        .iter()
        .flat_map(|x| p.parse(x))
        .filter(|f| gate.admit(true, f.discontinuity, f.keyframe))
        .collect();
    assert_eq!(
        frame_nos(&f),
        [7, 13, 16, 14, 15],
        "B1/B2 reference the P the gate dropped"
    );
}

#[test]
fn a_gap_leaves_its_loss_to_the_gate() {
    // The P after the gap and the B predicted from it decode from the stream's own
    // anchors, so the parser passes them: the gate drops and counts them as loss.
    let mut p = H264Parser::new();
    let mut lost = pic_au(0x41, 0x98, 9);
    lost.discontinuity = true;
    let pes = [
        make_pes(vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00], Some(7 * 3750)),
        lost,
        pic_au(0x01, 0x9C, 8),
    ];
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(frame_nos(&f), [7, 9, 8]);
    let mut gate = crate::resync::ResyncGate::new();
    for x in &f {
        gate.admit(true, x.discontinuity, x.keyframe);
    }
    assert_eq!(gate.dropped_total(), 2);
}

#[test]
fn a_continuous_open_gop_keeps_its_leading_b_pictures() {
    // The leading B7/B8 predict from P6, which the output holds.
    let mut p = H264Parser::new();
    let mut pes = vec![make_pes(vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00], Some(0))];
    pes.extend(open_gop(0).into_iter().skip(3));
    pes.extend(open_gop(6));
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(frame_nos(&f), [0, 6, 4, 5, 9, 7, 8, 12, 10, 11]);
}

/// `pic_au` carrying a DTS (`dts` frames) when it differs from its PTS.
fn pic_au_dts(hdr: u8, body: u8, frame: i64, dts: i64) -> Packet {
    let mut p = pic_au(hdr, body, frame);
    p.dts = (dts != frame).then_some(dts * 3750);
    p
}

// Decode order IDR P B B, then an open GOP I B B P whose I decodes `skip` frames late.
fn decode_clock_run(skip: i64) -> Vec<i64> {
    let s = skip;
    let pes = [
        pic_au_dts(0x65, 0x88, 1, 0),
        pic_au_dts(0x41, 0x98, 4, 1),
        pic_au_dts(0x01, 0x9C, 2, 2),
        pic_au_dts(0x01, 0x9C, 3, 3),
        pic_au_dts(0x61, 0x88, 7 + s, 4 + s),
        pic_au_dts(0x01, 0x9C, 5 + s, 5 + s),
        pic_au_dts(0x01, 0x9C, 6 + s, 6 + s),
        pic_au_dts(0x41, 0x98, 10 + s, 7 + s),
    ];
    let mut p = H264Parser::new();
    frame_nos(&pes.iter().flat_map(|x| p.parse(x)).collect::<Vec<_>>())
}

#[test]
fn the_decode_clock_tells_a_join_of_a_frame_or_two() {
    assert_eq!(decode_clock_run(0), [1, 4, 2, 3, 7, 5, 6, 10]);
    // Within the PTS-only window, but the decode clock skipped: another clip.
    assert_eq!(decode_clock_run(2), [1, 4, 2, 3, 9, 12]);
}

#[test]
fn a_closed_gop_title_keeps_every_picture() {
    let idr = |frame: i64| make_pes(vec![0x00, 0x00, 0x01, 0x65, 0x88, 0x00], Some(frame * 3750));
    let pes = [
        idr(0),
        pic_au(0x41, 0x98, 3),
        pic_au(0x01, 0x9C, 1),
        pic_au(0x01, 0x9C, 2),
        idr(4),
        pic_au(0x41, 0x98, 7),
        pic_au(0x01, 0x9C, 5),
        pic_au(0x01, 0x9C, 6),
    ];
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(frame_nos(&f), [0, 3, 1, 2, 4, 7, 5, 6]);
}

// The escaped slice header must be unescaped at the parse call site: a second slice with
// first_mb_in_slice=65535 (00 00 03 escape) is intra only when read unescaped.
#[test]
fn parse_unescapes_later_slice_header_before_reading_it() {
    let au = vec![
        0x00, 0x00, 0x01, 0x61, 0x88, 0x00, // slice 1: first_mb=0, I
        0x00, 0x00, 0x01, 0x61, 0x00, 0x00, 0x03, 0x80, 0x00, 0x30, // slice 2: 65535, I
    ];
    let mut parser = H264Parser::new();
    let frames = parser.parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1);
    assert!(
        frames[0].keyframe,
        "every slice reads intra only if the escape byte is removed"
    );
}

// The gap flag on a PES must reach the frame, or the resync gate never arms for H.264.
#[test]
fn pes_discontinuity_propagates_to_frame() {
    let au = vec![0x00, 0x00, 0x01, 0x61, 0x88, 0x00];
    for flag in [true, false] {
        let mut pes = make_pes(au.clone(), Some(0));
        pes.discontinuity = flag;
        let frames = H264Parser::new().parse(&pes);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].discontinuity, flag);
    }
}

// Guard the promotion's precision: a non-intra (P) AU must NOT become a
// keyframe, or resync would resume on inter-referenced dropped data.
#[test]
fn inter_coded_access_unit_is_not_a_keyframe() {
    // Same NAL type 1, but slice_type = 0 (P): ue "1", so with first_mb = 0
    // the byte is "1" + "1" padded = 0b1100_0000 = 0xC0.
    let au = vec![0x00, 0x00, 0x01, 0x61, 0xC0, 0x00];
    let mut parser = primed();
    let frames = parser.parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].coding.map(|c| c.coding_type()),
        Some(CodingType::P),
        "the slice header measures a P picture",
    );
    assert!(
        !frames[0].keyframe,
        "an inter-coded access unit must never be a keyframe",
    );
}

// A picture whose FIRST slice is I but whose LATER slice is P/B is not a
// clean random-access point: the open-GOP promotion must require EVERY slice
// of the picture to be intra, not trust the first slice alone.
#[test]
fn a_mixed_slice_picture_with_a_p_slice_is_not_promoted() {
    // One picture, two slices: I at first_mb 0 (0x88, slice_type=7), then P at
    // first_mb 1 (ue '010', slice_type '1', stop '1' -> 0x58). NAL type 1 -> 0x61.
    let au = vec![
        0x00, 0x00, 0x01, 0x61, 0x88, // I slice, first_mb 0
        0x00, 0x00, 0x01, 0x61, 0x58, // P slice, first_mb 1 (same picture)
        0x00,
    ];
    let mut parser = primed();
    let frames = parser.parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1, "one PES access unit → one frame");
    assert_eq!(
        frames[0].coding.map(|c| c.coding_type()),
        Some(CodingType::P),
        "a picture with a P slice is a P picture",
    );
    assert!(
        !frames[0].keyframe,
        "a picture with a P slice is not a random-access point and must not promote",
    );
}

// 1080i open-GOP anchor (heuristic, not spec-guaranteed; recovery_point SEI §D.2.8 is
// authoritative): an I first field with a P second field is promoted.
#[test]
fn field_coded_i_then_p_pair_is_a_keyframe() {
    // I field: slices at first_mb 0 (0x88) and 1 ('010'+'0001000'+stop -> 0x42 0x20);
    // P field: slices at first_mb 0 (0xC0) and 1 (0x58). NAL type 1 -> 0x61.
    let au = vec![
        0x00, 0x00, 0x01, 0x61, 0x88, // I field, first_mb 0
        0x00, 0x00, 0x01, 0x61, 0x42, 0x20, // I field, first_mb 1
        0x00, 0x00, 0x01, 0x61, 0xC0, // P field, first_mb 0
        0x00, 0x00, 0x01, 0x61, 0x58, // P field, first_mb 1
        0x00,
    ];
    let frames = H264Parser::new().parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].coding.map(|c| c.coding_type()),
        Some(CodingType::I)
    );
    assert!(
        frames[0].keyframe,
        "an I/P field pair is an open-GOP anchor"
    );
}

// A second-field slice whose slice_type is truncated still starts a new picture
// (first_mb 0), so it must not veto the I first field.
#[test]
fn truncated_second_field_slice_type_does_not_block_promotion() {
    // I field (0x88), then first_mb 0 with nothing after it (0x80: '1', then zeros).
    let au = vec![0x00, 0x00, 0x01, 0x61, 0x88, 0x00, 0x00, 0x01, 0x61, 0x80];
    let frames = H264Parser::new().parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1);
    assert!(
        frames[0].keyframe,
        "second-field header truncation is not a veto"
    );
}

// MVC dependent-view (Blu-ray 3D right-eye) passthrough: an intra dependent
// view is not an independent random-access anchor, so it must NOT be
// promoted to a keyframe even when every slice is intra.
#[test]
fn an_intra_mvc_dependent_view_is_not_promoted() {
    // Single non-IDR I slice, as in open_gop_intra_access_unit_is_a_keyframe.
    let au = vec![0x00, 0x00, 0x01, 0x61, 0x88, 0x00];
    let mut parser = H264Parser::new().with_mvc_passthrough(true);
    let frames = parser.parse(&make_pes(au, Some(0)));
    assert_eq!(frames.len(), 1);
    assert!(
        !frames[0].keyframe,
        "an MVC dependent view is never an independent anchor, intra or not",
    );
}

// --- keyframe parameter-set re-assert: exact bytes + no whole-frame copy --- Must produce
// EXACTLY: active SPS, active PPS, then the AU's own NALs, each length-prefixed.
#[test]
fn keyframe_param_reassert_emits_exact_bytes() {
    fn annexb(nal: &[u8]) -> Vec<u8> {
        let mut v = vec![0x00, 0x00, 0x01];
        v.extend_from_slice(nal);
        v
    }
    const SPS: [u8; 5] = [0x67, 0x42, 0x00, 0x1E, 0xAB];
    const PPS: [u8; 3] = [0x68, 0xCE, 0x01];
    const IDR1: [u8; 4] = [0x65, 0x88, 0x84, 0x21];
    const IDR2: [u8; 4] = [0x65, 0x88, 0x11, 0x22];

    let mut parser = H264Parser::new();

    // AU1: SPS + PPS + IDR. Both parameter sets are first-of-type, so they
    // seed avcC and are stripped from the in-band scan output; the keyframe
    // re-assert then splices them back in ahead of the slice.
    let au1 = [annexb(&SPS), annexb(&PPS), annexb(&IDR1)].concat();
    let f1 = parser.parse(&make_pes(au1, Some(0)));
    assert_eq!(
        f1[0].data,
        vec![
            0x00, 0x00, 0x00, 0x05, 0x67, 0x42, 0x00, 0x1E, 0xAB, // SPS
            0x00, 0x00, 0x00, 0x03, 0x68, 0xCE, 0x01, // PPS
            0x00, 0x00, 0x00, 0x04, 0x65, 0x88, 0x84, 0x21, // IDR slice
        ],
        "keyframe must emit length-prefixed SPS, PPS, then the slice"
    );

    // AU2: BARE keyframe — the source omits the parameter sets. The active
    // set must be re-asserted ahead of the slice, byte-identically.
    let f2 = parser.parse(&make_pes(annexb(&IDR2), Some(3600)));
    assert_eq!(
        f2[0].data,
        vec![
            0x00, 0x00, 0x00, 0x05, 0x67, 0x42, 0x00, 0x1E, 0xAB, // SPS
            0x00, 0x00, 0x00, 0x03, 0x68, 0xCE, 0x01, // PPS
            0x00, 0x00, 0x00, 0x04, 0x65, 0x88, 0x11, 0x22, // IDR slice
        ],
        "bare keyframe must re-assert the active SPS/PPS ahead of the slice"
    );
}

// The keyframe param-set re-assert is spliced in place: a fresh full-size buffer would
// reallocate and copy the whole frame at every keyframe.
#[test]
fn keyframe_param_reassert_does_not_reallocate_the_frame() {
    let mut parser = H264Parser::new();
    // AU1 seeds the active SPS/PPS. A ~200-byte SPS makes the re-assert prefix exceed the
    // incidental `+64` slack in `frame_data`'s capacity, which a tiny one would fit in.
    let mut big_sps = vec![0x42, 0x00, 0x1E];
    big_sps.extend(std::iter::repeat_n(0xAB, 200));
    let au1 = [
        h264_nal(0x67, &big_sps),
        h264_nal(0x68, &[0xCE, 0x01]),
        h264_nal(0x65, &[0x88; 4096]),
    ]
    .concat();
    parser.parse(&make_pes(au1, Some(0)));

    // A run of BARE keyframes (source omits the parameter sets), each of
    // which takes the re-assert path. Payload sized like a real coded
    // picture so a reallocation would be the expensive one.
    PARAM_REASSERT_REALLOCS.with(|c| c.set(0));
    for i in 0..30i64 {
        let au = h264_nal(0x65, &vec![0x88u8; 300_000]);
        let f = parser.parse(&make_pes(au, Some(3600 * (i + 1))));
        // The re-assert really happened (otherwise the count is vacuously 0):
        // length-prefixed slice + SPS (4+1+body) + PPS (4+1+2).
        assert_eq!(
            f[0].data.len(),
            (4 + 1 + 300_000) + (4 + 1 + big_sps.len()) + (4 + 1 + 2),
            "keyframe {i} must carry the re-asserted parameter sets"
        );
    }
    let reallocs = PARAM_REASSERT_REALLOCS.with(|c| c.get());
    assert_eq!(
        reallocs, 0,
        "the parameter-set splice must fit in the reserved headroom; \
             {reallocs} of 30 keyframes reallocated the whole frame"
    );
}

// The NALs of a length-prefixed frame, and the PPS (type 8) payloads among them.
fn h264_nals_in(frame: &[u8]) -> Vec<&[u8]> {
    crate::hevc::prefixed_nals(frame, 4)
        .map(|(_, n)| n)
        .collect()
}
fn h264_pps_bodies(frame: &[u8]) -> Vec<&[u8]> {
    h264_nals_in(frame)
        .into_iter()
        .filter(|n| n[0] & 0x1F == 8)
        .map(|n| &n[1..])
        .collect()
}
fn h264_nal(t: u8, body: &[u8]) -> Vec<u8> {
    let mut v = vec![0x00, 0x00, 0x01, t];
    v.extend_from_slice(body);
    v
}

#[test]
fn mvc_passthrough_keeps_param_sets_inband() {
    // A dependent-view access unit: subset SPS (NAL 15) + PPS (NAL 8) +
    // coded-slice-extension (NAL 20). No IDR (type 5), so keyframe stays
    // false and there is no keyframe re-assertion.
    let au = || {
        let mut d = Vec::new();
        d.extend_from_slice(&h264_nal(0x6F, &[0x80, 0x00, 0x33, 0xAA])); // subset SPS (15)
        d.extend_from_slice(&h264_nal(0x68, &[0xCE, 0x01])); // PPS (8)
        d.extend_from_slice(&h264_nal(0x74, &[0x11, 0x22])); // slice-ext (20)
        d
    };

    // Normal parser strips the PPS from a non-keyframe AU (it is captured for
    // the avcC and, without an IDR, never re-asserted in-band).
    let mut normal = H264Parser::new();
    let f = normal.parse(&make_pes(au(), Some(90000)));
    assert_eq!(f.len(), 1);
    assert!(
        !frame_nal_types(&f[0].data).contains(&8),
        "normal parser strips PPS from a non-keyframe AU: {:?}",
        frame_nal_types(&f[0].data)
    );

    // Passthrough keeps EVERY parameter set in-band, so each dependent frame
    // is a self-contained access unit for a BlockAdditional.
    let mut pt = H264Parser::new().with_mvc_passthrough(true);
    let f = pt.parse(&make_pes(au(), Some(90000)));
    assert_eq!(f.len(), 1);
    let types = frame_nal_types(&f[0].data);
    assert!(types.contains(&15), "subset SPS kept in-band: {types:?}");
    assert!(
        types.contains(&8),
        "PPS kept in-band under passthrough: {types:?}"
    );
    assert!(types.contains(&20), "slice kept: {types:?}");
}

#[test]
fn parser_for_mvc_dependent_h264_is_passthrough() {
    // The dependent-view stream must get a passthrough parser: a PPS in a
    // non-keyframe AU is kept in-band, not stripped like the base parser.
    let mut p = crate::codec::parser_for_mvc_dependent(titles::Codec::H264, false);
    let mut d = Vec::new();
    d.extend_from_slice(&h264_nal(0x68, &[0xCE, 0x01])); // PPS (8)
    d.extend_from_slice(&h264_nal(0x74, &[0x11, 0x22])); // slice-ext (20)
    let f = p.parse(&make_pes(d, Some(90000)));
    assert_eq!(f.len(), 1);
    let types = frame_nal_types(&f[0].data);
    assert!(
        types.contains(&8),
        "dependent parser keeps PPS in-band (passthrough): {types:?}"
    );
}

#[test]
fn mvc_passthrough_with_idr_does_not_reassert_param_sets() {
    // With an IDR present (keyframe=true), passthrough must NOT re-assert the
    // param sets (the `keyframe && !mvc` guard), so SPS/PPS appear exactly
    // once — a duplicate would corrupt the dependent BlockAdditional.
    let mut p = H264Parser::new().with_mvc_passthrough(true);
    let mut d = Vec::new();
    d.extend_from_slice(&h264_nal(0x67, &[0x42, 0x00, 0x1E, 0x01])); // SPS (7)
    d.extend_from_slice(&h264_nal(0x68, &[0xCE, 0x01])); // PPS (8)
    d.extend_from_slice(&h264_nal(0x65, &[0x88, 0x00])); // IDR slice (5)
    let f = p.parse(&make_pes(d, Some(90000)));
    assert_eq!(f.len(), 1);
    let types = frame_nal_types(&f[0].data);
    assert_eq!(
        types.iter().filter(|&&t| t == 7).count(),
        1,
        "exactly one SPS, no keyframe re-assert under passthrough: {types:?}"
    );
    assert_eq!(
        types.iter().filter(|&&t| t == 8).count(),
        1,
        "exactly one PPS, no keyframe re-assert under passthrough: {types:?}"
    );
}

#[test]
fn h264_populates_measured_coding_type_and_source() {
    use super::super::coding::CodingType;
    // Slice-header body = first_mb_in_slice=0 ('1') then slice_type ue(v):
    // 0x88='1 0001000'->I (7); 0x98='1 00110..'->P (5); 0x9C='1 00111..'->B (6).
    let src = crate::SourcePos::at_byte(8192);
    let parse = |nal_type: u8, body: u8| {
        let mut p = primed();
        let mut pe = make_pes(h264_nal(nal_type, &[body]), Some(0));
        pe.source = Some(src);
        p.parse(&pe)
    };

    // IDR carrying an I-slice → keyframe + MEASURED I; source carried; H.264
    // field order is not decoded, so it is honestly absent (not guessed).
    let fi = parse(NAL_SLICE_IDR, 0x88);
    assert_eq!(fi.len(), 1);
    assert!(fi[0].keyframe, "IDR is a keyframe");
    let ci = fi[0].coding.expect("H.264 frame carries PictureInfo");
    assert_eq!(ci.coding_type(), CodingType::I, "slice_type 7 → I");
    assert!(
        ci.field_order().is_none(),
        "H.264 field order undecoded → None, never faked"
    );
    assert_eq!(
        fi[0].source.unwrap().byte,
        8192,
        "source provenance carried"
    );

    // Non-IDR P / B slices → MEASURED P / B, not keyframes.
    let fp = parse(NAL_SLICE_NON_IDR, 0x98);
    assert_eq!(
        fp[0].coding.unwrap().coding_type(),
        CodingType::P,
        "slice_type 5 → P"
    );
    assert!(!fp[0].keyframe);
    let fb = parse(NAL_SLICE_NON_IDR, 0x9C);
    assert_eq!(
        fb[0].coding.unwrap().coding_type(),
        CodingType::B,
        "slice_type 6 → B"
    );
}

// End-to-end sparse-PTS reconstruction: a program-stream source that
// stamps PTS only on each GOP's I-frame must yield distinct, display-
// ordered PTS for every frame. Without reorder, non-anchors collapse.
#[test]
fn h264_ps_reorder_reconstructs_distinct_display_pts() {
    use super::super::coding::CodingType;
    // slice bodies: 0x88 → I (IDR), 0x98 → P, 0x9C → B (non-IDR).
    // Decode order of a classic single-B GOP: I P B P B.
    let gop = |anchor_pts: Option<i64>| {
        vec![
            (NAL_SLICE_IDR, 0x88u8, anchor_pts),
            (NAL_SLICE_NON_IDR, 0x98, None),
            (NAL_SLICE_NON_IDR, 0x9C, None),
            (NAL_SLICE_NON_IDR, 0x98, None),
            (NAL_SLICE_NON_IDR, 0x9C, None),
        ]
    };

    let feed = |reorder: bool| -> Vec<super::super::AccessUnit> {
        let mut p = H264Parser::new().with_ps_reorder(reorder);
        let mut out = Vec::new();
        // Two GOPs; the second I carries an anchor 5 frames later (90 kHz:
        // 5 * 3750 = 18750 ticks) so the reorder can calibrate a duration.
        for (nal, body, pts) in gop(Some(0)).into_iter().chain(gop(Some(18750))) {
            out.extend(p.parse(&make_pes(h264_nal(nal, &[body]), pts)));
        }
        out.extend(p.flush());
        out
    };

    // With reorder ON: all 10 frames emitted, every PTS distinct.
    let recon = feed(true);
    assert_eq!(recon.len(), 10, "no frame dropped");
    let mut pts: Vec<i64> = recon.iter().map(|f| f.pts_ns).collect();
    let n = pts.len();
    pts.sort_unstable();
    pts.dedup();
    assert_eq!(
        pts.len(),
        n,
        "reconstructed PTS are all distinct (no DTS collision)"
    );

    // The GOP's first-displayed frame is the I; the B in decode position 2
    // must display BEFORE the P in decode position 1 (classic reorder).
    let g1 = &recon[0..5];
    assert_eq!(g1[0].coding.unwrap().coding_type(), CodingType::I);
    assert!(
        g1[2].pts_ns < g1[1].pts_ns,
        "B (decode idx 2) displays before its forward-anchor P (decode idx 1)"
    );
    assert_eq!(g1[0].pts_ns, 0, "GOP anchor locks the I to its true PTS");

    // With reorder OFF (transport-stream behaviour) the non-anchor frames share one PTS.
    let raw = feed(false);
    let collisions = raw.iter().filter(|f| f.pts_ns == 0).count();
    assert!(
        collisions >= 4,
        "without reorder the sparse-PTS frames collide on the anchor's 0 (got {collisions})"
    );
}

// PPS id 0 = body A (→ avcC), redefined to B, then switched back to A: the revert must be
// emitted in-band or the A segment decodes against stale B.
#[test]
fn h264_emits_switch_back_to_codecprivate_pps() {
    let a = [0xA1u8, 0xA2];
    let b = [0xB1u8, 0xB2, 0xB3];
    let mut p = H264Parser::new();
    // AU1: SPS (seed avcC) + PPS-A (seed) + IDR.
    p.parse(&make_pes(
        [
            h264_nal(0x67, &[0x42, 0x00, 0x1E, 0xAB]),
            h264_nal(0x68, &a),
            h264_nal(0x65, &[1]),
        ]
        .concat(),
        Some(0),
    ));
    // AU2 IDR: the same SPS and PPS redefined to B, each written once.
    let f2 = p.parse(&make_pes(
        [
            h264_nal(0x67, &[0x42, 0x00, 0x1E, 0xAB]),
            h264_nal(0x68, &b),
            h264_nal(0x65, &[2]),
        ]
        .concat(),
        Some(1),
    ));
    assert_eq!(frame_nal_types(&f2[0].data), [7, 8, 5]);
    assert_eq!(h264_pps_bodies(&f2[0].data), [&b[..]], "redefined PPS-B");
    // A bare IDR (no PPS) re-asserts the active PPS-B, not avcC's A.
    let bare = p.parse(&make_pes(h264_nal(0x65, &[3]), Some(2)));
    assert_eq!(h264_pps_bodies(&bare[0].data), [&b[..]]);
    // AU3 IDR: back to A (== avcC) — must be emitted in-band (active was B).
    let f3 = p.parse(&make_pes(
        [h264_nal(0x68, &a), h264_nal(0x65, &[3])].concat(),
        Some(2),
    ));
    assert!(
        h264_pps_bodies(&f3[0].data).contains(&&a[..]),
        "switch back to avcC PPS-A must be emitted in-band"
    );
    // AU4 IDR: B again. AU5, a P picture, back to A: the change alone must emit it.
    p.parse(&make_pes(
        [h264_nal(0x68, &b), h264_nal(0x65, &[4])].concat(),
        Some(3),
    ));
    let f5 = p.parse(&make_pes(
        [h264_nal(0x68, &a), h264_nal(0x41, &[0x98])].concat(),
        Some(4),
    ));
    assert!(!f5[0].keyframe);
    assert!(
        h264_pps_bodies(&f5[0].data).contains(&&a[..]),
        "a switch back at a non-keyframe must be emitted in-band"
    );
}

// --- AUD is stripped; SPS/PPS seed avcC and re-assert at the keyframe ---

#[test]
fn aud_stripped_param_sets_reasserted_at_keyframe() {
    let mut parser = H264Parser::new();

    let data = [
        h264_nal(0x09, &[0xF0]), // AUD: always dropped
        h264_nal(0x67, &[0x42, 0x00, 0x1E, 0xAB]),
        h264_nal(0x68, &[0xCE, 0x01]),
        h264_nal(0x65, &[0x88, 0x00]),
    ]
    .concat();
    let frames = parser.parse(&make_pes(data, Some(0)));
    assert_eq!(frames.len(), 1);

    assert!(parser.codec_private().is_some(), "SPS/PPS seed avcC");
    assert_eq!(
        frame_nal_types(&frames[0].data),
        vec![7, 8, 5],
        "keyframe: SPS+PPS re-asserted ahead of IDR, AUD dropped"
    );
}

// --- PTS (presentation) used for the MKV block timecode, not DTS ---

#[test]
fn pts_preferred_over_dts() {
    let mut parser = primed();

    let mut data = Vec::new();
    data.extend_from_slice(&[0x00, 0x00, 0x01]);
    data.push(0x41);
    data.extend_from_slice(&[0x00, 0x10]);

    let pes = Packet {
        source: None,
        pid: 0x1011,
        pts: Some(180000), // 2 seconds (presentation)
        dts: Some(90000),  // 1 second (decode)
        data,
        discontinuity: false,
    };
    let frames = parser.parse(&pes);
    assert_eq!(frames.len(), 1);
    // PTS must be used — MKV block timecodes are presentation timestamps.
    assert_eq!(frames[0].pts_ns, 2_000_000_000);
}

// --- mid-title param-set redefinition emitted in-band ---

/// Collect the NAL types from a length-prefixed frame_data buffer.
fn frame_nal_types(fd: &[u8]) -> Vec<u8> {
    h264_nals_in(fd).iter().map(|n| n[0] & 0x1F).collect()
}

// The parameter sets a later bare keyframe re-asserts are the ACTIVE ones, not the first-seen
// avcC copy: a player re-applies avcC at every keyframe, so reverting would undo the change.
#[test]
fn a_bare_keyframe_reasserts_the_active_param_sets_not_the_avcc_copy() {
    // Both PPS have id 0.
    let au = |sps: Option<u8>, pps: Option<u8>, slice: &[u8]| {
        let mut d = Vec::new();
        if let Some(b) = sps {
            d.extend_from_slice(&[0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E, b]);
        }
        if let Some(b) = pps {
            d.extend_from_slice(&[0x00, 0x00, 0x01, 0x68, b]);
        }
        d.extend_from_slice(&[0x00, 0x00, 0x01]);
        d.extend_from_slice(slice);
        d
    };
    let mut parser = H264Parser::new();
    parser.parse(&make_pes(
        au(Some(0xAA), Some(0x91), &[0x65, 0x10]),
        Some(0),
    ));
    // Mid-title redefinition of both sets, on a non-keyframe access unit.
    let f = parser.parse(&make_pes(
        au(Some(0xBB), Some(0xA2), &[0x41, 0x9A]),
        Some(3000),
    ));
    assert_eq!(frame_nal_types(&f[0].data), vec![7, 8, 1]);
    // A bare IDR: SPS then PPS, both the redefined bodies.
    let f = parser.parse(&make_pes(au(None, None, &[0x65, 0x10]), Some(6000)));
    let n = h264_nals_in(&f[0].data);
    assert_eq!(frame_nal_types(&f[0].data), vec![7, 8, 5]);
    assert_eq!(n[0].last(), Some(&0xBB), "active SPS, not the avcC copy");
    assert_eq!(n[1].last(), Some(&0xA2), "active PPS, not the avcC copy");
}

#[test]
fn slice_types_map_to_coding_types() {
    use CodingType::{B, I, P};
    let expect = [P, B, I, P, I, P, B, I, P, I];
    for (st, want) in expect.into_iter().enumerate() {
        assert_eq!(h264_slice_coding_type(st as u32), Some(want), "{st}");
    }
    assert_eq!(h264_slice_coding_type(10), None);
    assert_eq!(h264_slice_coding_type(u32::MAX), None);
}

// ISO 14496-15 §5.3.3.1.2: every profile whose SPS carries chroma_format_idc and bit depths
// gets the 4 avcC extension bytes; Baseline/Main/Extended must not.
#[test]
fn avcc_extension_bytes_follow_exactly_the_chroma_carrying_profiles() {
    for profile in [
        100u8, 110, 122, 144, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135,
    ] {
        let sps = build_high_profile_sps(profile, 1, 0, 0);
        let mut parser = H264Parser::new();
        feed_sps_pps(&mut parser, &sps);
        let cp = parser.codec_private().expect("avcC");
        assert_eq!(cp.len(), sps.len() + 14 + 4, "profile {profile}");
    }
    for profile in [66u8, 77, 88] {
        let sps = build_high_profile_sps(profile, 1, 0, 0);
        let mut parser = H264Parser::new();
        feed_sps_pps(&mut parser, &sps);
        let cp = parser.codec_private().expect("avcC");
        assert_eq!(cp.len(), sps.len() + 14, "profile {profile}");
    }
}

// An IDR whose SPS changed but whose PPS did not: the re-asserted PPS must follow
// the new SPS (§7.3.2.2: a PPS is parsed against its SPS).
#[test]
fn reasserted_pps_follows_a_redefined_sps() {
    let mut parser = H264Parser::new();
    let au = |sps: u8| {
        let mut d = vec![0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E, sps];
        d.extend_from_slice(&[0x00, 0x00, 0x01, 0x68, 0x11]);
        d.extend_from_slice(&[0x00, 0x00, 0x01, 0x65, 0x10, 0x20]);
        d
    };
    parser.parse(&make_pes(au(0xAA), Some(0)));
    let f = parser.parse(&make_pes(au(0xAB), Some(90000)));
    assert_eq!(frame_nal_types(&f[0].data), vec![7, 8, 5]);
}

#[test]
fn repeated_identical_param_sets_reasserted_each_keyframe() {
    let mut parser = H264Parser::new();
    let mut au = Vec::new();
    au.extend_from_slice(&[0x00, 0x00, 0x01]);
    au.extend_from_slice(&[0x67, 0x42, 0x00, 0x1E, 0xAA]);
    au.extend_from_slice(&[0x00, 0x00, 0x01]);
    au.extend_from_slice(&[0x68, 0x11]);
    au.extend_from_slice(&[0x00, 0x00, 0x01]);
    au.extend_from_slice(&[0x65, 0x10]);
    // Two identical AUs, each a keyframe: each re-asserts the active SPS/PPS
    // in-band even though unchanged, so a decoder that dropped them at a
    // reset recovers at every IDR. Frame = SPS, PPS, IDR.
    parser.parse(&make_pes(au.clone(), Some(0)));
    let f = parser.parse(&make_pes(au, Some(90000)));
    assert_eq!(
        frame_nal_types(&f[0].data),
        vec![7, 8, 5],
        "each keyframe re-asserts the active SPS/PPS in-band"
    );
}

#[test]
fn many_empty_nals_do_not_overflow_stack() {
    // Tens of thousands of adjacent start codes are empty NALs: NalIterator must skip them
    // by looping, not recursing.
    let mut data = Vec::new();
    // 50_000 back-to-back 3-byte start codes → 50_000 empty NALs.
    for _ in 0..50_000 {
        data.extend_from_slice(&[0x00, 0x00, 0x01]);
    }
    // One real NAL at the end so the iterator yields something.
    data.extend_from_slice(&[0x41, 0xAA, 0xBB]);

    let mut parser = primed();
    let frames = parser.parse(&make_pes(data, Some(0)));
    // Exactly one populated frame; the empty NALs are skipped without
    // overflowing.
    assert_eq!(frames.len(), 1);
    let fd = &frames[0].data;
    let len = u32::from_be_bytes([fd[0], fd[1], fd[2], fd[3]]) as usize;
    assert_eq!(len, 3, "the single real NAL is length-prefixed");
    assert_eq!(fd[4], 0x41);
}

// --- avcC exact byte layout (ISO 14496-15 §5.2.4.1) ---

#[test]
fn avcc_exact_length_fields_and_payload() {
    // The fixed AVCDecoderConfigurationRecord header and length fields, with a Main Profile
    // SPS (profile_idc 77), which takes no extension bytes.
    let mut parser = H264Parser::new();
    let mut data = Vec::new();
    data.extend_from_slice(&[0x00, 0x00, 0x01]);
    data.extend_from_slice(&[0x67, 0x4D, 0x00, 0x28, 0xAB, 0xCD]); // SPS, 6 bytes, Main Profile (77)
    data.extend_from_slice(&[0x00, 0x00, 0x01]);
    data.extend_from_slice(&[0x68, 0xEE, 0x3C]); // PPS, 3 bytes
    // A slice so a frame is produced (not required for codec_private though).
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0x65, 0x11]);
    parser.parse(&make_pes(data, Some(0)));

    let cp = parser.codec_private().expect("avcC");
    // Fixed header.
    assert_eq!(cp[0], 1, "configurationVersion");
    assert_eq!(cp[1], 0x4D, "AVCProfileIndication = SPS[1]");
    assert_eq!(cp[2], 0x00, "profile_compatibility = SPS[2]");
    assert_eq!(cp[3], 0x28, "AVCLevelIndication = SPS[3]");
    assert_eq!(cp[4], 0xFF, "lengthSizeMinusOne nibble (4-byte prefix)");
    assert_eq!(cp[5], 0xE1, "numSPS = 1");
    // sequenceParameterSetLength (16-bit BE) = 6.
    assert_eq!(u16::from_be_bytes([cp[6], cp[7]]), 6, "SPS length field");
    // SPS body follows verbatim.
    assert_eq!(&cp[8..14], &[0x67, 0x4D, 0x00, 0x28, 0xAB, 0xCD]);
    // numPPS = 1.
    assert_eq!(cp[14], 1, "numPPS");
    // pictureParameterSetLength (16-bit BE) = 3.
    assert_eq!(u16::from_be_bytes([cp[15], cp[16]]), 3, "PPS length field");
    // PPS body verbatim.
    assert_eq!(&cp[17..20], &[0x68, 0xEE, 0x3C]);
    // Record length is exactly the sum of its parts — no extension bytes for Main Profile.
    assert_eq!(cp.len(), 20);
}

// avcC needs a PPS and an SPS of at least the 4 bytes it copies profile and level from.
#[test]
fn codec_private_is_none_without_a_whole_sps_and_a_pps() {
    let sps = h264_nal(0x67, &[0x42, 0x00, 0x1E, 0xAA]);
    for (name, data) in [
        ("nothing fed", Vec::new()),
        (
            "SPS under 4 bytes",
            [h264_nal(0x67, &[0x42]), h264_nal(0x68, &[0x11])].concat(),
        ),
        ("no PPS", [sps, h264_nal(0x65, &[0x10])].concat()),
    ] {
        let mut parser = H264Parser::new();
        parser.parse(&make_pes(data, Some(0)));
        assert!(parser.codec_private().is_none(), "{name}");
    }
}

// --- NAL type extraction: forbidden_zero_bit + nal_ref_idc are masked ---

#[test]
fn nal_type_masks_high_three_bits() {
    // nal_type = byte0 & 0x1F. forbidden_zero_bit (bit 7) and nal_ref_idc
    // (bits 6-5) must not affect type detection: 0x65 (ref_idc=3) and 0x25
    // (ref_idc=1) are both IDR (type 5), both keyframes.
    for idr_hdr in [0x65u8, 0x25, 0x05, 0x85] {
        let mut parser = H264Parser::new();
        let data = vec![0x00, 0x00, 0x01, idr_hdr, 0x10, 0x20];
        let f = parser.parse(&make_pes(data, Some(0)));
        assert_eq!(f.len(), 1);
        assert!(
            f[0].keyframe,
            "header {idr_hdr:#x} is NAL type 5 (IDR) → keyframe"
        );
    }
}

#[test]
fn sps_recognized_regardless_of_ref_idc() {
    // SPS is type 7; header 0x67 (ref_idc 3) and 0x27 (ref_idc 1) are both
    // SPS and must seed codec_private identically.
    for sps_hdr in [0x67u8, 0x27] {
        let mut parser = H264Parser::new();
        let mut data = vec![0x00, 0x00, 0x01, sps_hdr, 0x42, 0x00, 0x1E, 0xAA];
        data.extend_from_slice(&[0x00, 0x00, 0x01, 0x68, 0x11]); // PPS
        parser.parse(&make_pes(data, Some(0)));
        let cp = parser.codec_private().expect("avcC");
        assert_eq!(cp[1], 0x42, "profile from SPS[1] regardless of ref_idc");
    }
}

// --- 4-byte start code handling ---

#[test]
fn four_byte_start_code_parsed() {
    // A 4-byte start code (00 00 00 01) is skipped whole, so the NAL starts at its header.
    let mut parser = primed();
    let data = vec![0x00, 0x00, 0x00, 0x01, 0x41, 0xAA, 0xBB];
    let f = parser.parse(&make_pes(data, Some(0)));
    assert_eq!(f.len(), 1);
    let len = u32::from_be_bytes([f[0].data[0], f[0].data[1], f[0].data[2], f[0].data[3]]);
    // NAL = 0x41 0xAA 0xBB = 3 bytes (trailing 0xBB kept; not a zero).
    assert_eq!(len, 3);
    assert_eq!(&f[0].data[4..], &[0x41, 0xAA, 0xBB]);
}

#[test]
fn trailing_zeros_of_next_start_code_stripped_from_nal() {
    // The byte(s) before a following 4-byte start code (00 00 00 01) are
    // leading zeros of that start code, not RBSP, and must be stripped from
    // the current NAL — NAL 1 must not absorb the extra 00.
    let mut parser = primed();
    let mut data = vec![0x00, 0x00, 0x01, 0x41, 0xAA]; // NAL1 = 0x41 0xAA
    data.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x41, 0xBB]); // 4-byte SC
    let f = parser.parse(&make_pes(data, Some(0)));
    assert_eq!(f.len(), 1);
    // Walk length-prefixed NALs; first must be exactly 2 bytes (0x41 0xAA),
    // NOT 3 (it must not swallow the leading 0x00 of the next start code).
    let len1 = u32::from_be_bytes([f[0].data[0], f[0].data[1], f[0].data[2], f[0].data[3]]);
    assert_eq!(len1, 2, "NAL1 must not absorb the next start code's zeros");
    assert_eq!(&f[0].data[4..6], &[0x41, 0xAA]);
}

#[test]
fn param_set_only_pes_emits_no_frame() {
    // SPS and PPS are both stripped into avcC, so no NAL is left for a frame.
    let mut parser = H264Parser::new();
    let mut data = vec![0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E, 0xAA];
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0x68, 0x11]);
    let f = parser.parse(&make_pes(data, Some(0)));
    assert!(f.is_empty(), "param-set-only PES emits no frame");
    // But the avcC is captured.
    assert!(parser.codec_private().is_some());
}

#[test]
fn dts_fallback_when_pts_absent() {
    let mut parser = primed();
    let pes = Packet {
        dts: Some(90000),
        ..pes_packet(0x1011, None, vec![0x00, 0x00, 0x01, 0x41, 0x10])
    };
    let f = parser.parse(&pes);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].pts_ns, 1_000_000_000, "falls back to DTS");
}

#[test]
fn no_pts_no_dts_defaults_zero() {
    // No picture before it: a time would be repeated.
    let pes = pes_packet(0x1011, None, vec![0x00, 0x00, 0x01, 0x65, 0x88]);
    let f = H264Parser::new().parse(&pes);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].pts_ns, 0);
}

#[test]
fn no_start_code_emits_nothing() {
    for (name, data) in [
        ("empty PES", Vec::new()),
        ("no start code", vec![0x41, 0xAA, 0xBB, 0xCC]),
    ] {
        let f = H264Parser::new().parse(&make_pes(data, Some(0)));
        assert!(f.is_empty(), "{name}");
    }
}

// A set over avcC's 16-bit length field gives no record, not a truncated one.
#[test]
fn avcc_oversized_param_set_returns_none() {
    let big = vec![0x11u8; 70_000];
    for (name, sps, pps) in [
        ("SPS", &big[..], &[0x11][..]),
        ("PPS", &[0x42, 0x00, 0x1E, 0xAA][..], &big[..]),
    ] {
        let data = [h264_nal(0x67, sps), h264_nal(0x68, pps)].concat();
        let mut parser = H264Parser::new();
        parser.parse(&make_pes(data, Some(0)));
        assert!(parser.codec_private().is_none(), "oversized {name}");
    }
}

// --- High Profile avcC extension (ISO 14496-15 §5.3.3.1.2) ---

// A minimal High-Profile SPS: header, then ue(v) fields through bit_depth_chroma_minus8.
fn build_high_profile_sps(
    profile_idc: u8,
    chroma_format_idc: u32,
    luma: u32,
    chroma: u32,
) -> Vec<u8> {
    // separate_colour_plane_flag
    let plane = if chroma_format_idc == 3 { "0" } else { "" };
    let bits = format!(
        "{}{}{plane}{}{}1",
        ue_bits(0),
        ue_bits(chroma_format_idc),
        ue_bits(luma),
        ue_bits(chroma)
    );
    let mut sps = sps_nal(profile_idc, 0x00, 0x28, &bits);
    // `bits_to_bytes` pads two zero bytes, which the NAL scanner would strip.
    sps.truncate(sps.len() - 2);
    sps
}

#[test]
fn dts_info_walks_chroma_block_for_profile_144() {
    // sps_id 0, chroma 1, depths 0/0, no bypass/scaling, log2_max_frame_num_minus4 0,
    // poc type 2, 1 ref, no gaps, 1x1 MB, frame_mbs_only, direct8x8, no crop/VUI, stop.
    let bits = "1010110010110100111100 1".replace(' ', "");
    let mut bytes = vec![0x67, 144, 0x00, 0x28];
    let padded = format!("{bits:0<32}");
    for c in padded.as_bytes().chunks(8) {
        bytes.push(u8::from_str_radix(std::str::from_utf8(c).unwrap(), 2).unwrap());
    }
    let info = parse_sps_dts_info(&bytes).expect("sps parses");
    assert_eq!(info.log2_max_frame_num, 4);
}

fn feed_sps_pps(parser: &mut H264Parser, sps_bytes: &[u8]) {
    // Feed a PES containing: custom SPS + a minimal PPS + an IDR slice.
    let mut data = Vec::new();
    data.extend_from_slice(&[0x00, 0x00, 0x01]);
    data.extend_from_slice(sps_bytes);
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0x68, 0xCE, 0x01]); // PPS
    data.extend_from_slice(&[0x00, 0x00, 0x01, 0x65, 0x88]); // IDR
    parser.parse(&make_pes(data, Some(0)));
}

// ISO 14496-15 §5.3.3.1.2: the extension holds chroma_format_idc and the bit depths behind
// reserved one-bits, then num_of_sequence_parameter_set_ext = 0.
#[test]
fn avcc_high_profile_extension_carries_correct_values() {
    // 4:4:4 with unequal depths, so a luma/chroma swap shows.
    let sps = build_high_profile_sps(100, 3, 2, 5);
    let mut parser = H264Parser::new();
    feed_sps_pps(&mut parser, &sps);

    let cp = parser.codec_private().expect("avcC");
    assert_eq!(cp[sps.len() + 14..], [0xFF, 0xFA, 0xFD, 0x00]);
}

// ── SPS reader / DTS-info parsing, built from bit strings ──────────────────────

fn ue_bits(v: u32) -> String {
    let code = v + 1;
    let k = 31 - code.leading_zeros();
    let suffix = if k == 0 {
        String::new()
    } else {
        format!("{:0w$b}", code & ((1 << k) - 1), w = k as usize)
    };
    format!("{}1{}", "0".repeat(k as usize), suffix)
}

fn se_bits(v: i32) -> String {
    ue_bits(if v > 0 {
        2 * v as u32 - 1
    } else {
        (-2 * v) as u32
    })
}

fn bits_to_bytes(bits: &str) -> Vec<u8> {
    let padded = format!("{bits:0<w$}", w = bits.len().div_ceil(8) * 8 + 16);
    padded
        .as_bytes()
        .chunks(8)
        .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 2).unwrap())
        .collect()
}

fn sps_nal(profile: u8, constraints: u8, level: u8, bits: &str) -> Vec<u8> {
    let mut v = vec![0x67, profile, constraints, level];
    v.extend(bits_to_bytes(bits));
    v
}

// Everything after the (optional) chroma block, with `vui` appended: sps POC type 2, one
// ref frame, a 1x1 macroblock frame, no crop.
fn sps_tail(log2_minus4: u32, vui: Option<&str>) -> String {
    format!(
        "{}{}{}{}{}{}{}{}{}",
        ue_bits(log2_minus4),
        ue_bits(2),
        ue_bits(1),
        "0",
        ue_bits(0),
        ue_bits(0),
        "1",
        "00",
        vui.map_or("0".to_string(), |v| format!("1{v}")),
    )
}

fn hrd_bits(cpb_cnt_minus1: u32) -> String {
    let mut s = ue_bits(cpb_cnt_minus1) + "00000000";
    for _ in 0..=cpb_cnt_minus1 {
        s += "110";
    }
    s + &"0".repeat(20)
}

fn vui_bits(
    timing: Option<(u64, u64)>,
    nal: Option<u32>,
    vcl: Option<u32>,
    reorder: Option<u32>,
) -> String {
    let mut s = "0000".to_string();
    match timing {
        Some((n, t)) => s += &format!("1{n:032b}{t:032b}0"),
        None => s += "0",
    }
    for h in [nal, vcl] {
        match h {
            Some(c) => s += &format!("1{}", hrd_bits(c)),
            None => s += "0",
        }
    }
    if nal.is_some() || vcl.is_some() {
        s += "0";
    }
    s += "0";
    match reorder {
        Some(r) => s += &format!("10{}{}{}", ue_bits(0).repeat(4), ue_bits(r), ue_bits(r + 2)),
        None => s += "0",
    }
    s
}

fn info_of(profile: u8, level: u8, bits: &str) -> Option<SpsDtsInfo> {
    parse_sps_dts_info(&sps_nal(profile, 0, level, bits))
}

#[test]
fn sps_reader_signed_exp_golomb() {
    for (k, want) in [(0, 0), (1, 1), (2, -1), (3, 2), (4, -2), (5, 3), (6, -3)] {
        let bytes = bits_to_bytes(&ue_bits(k));
        let mut r = BitReader::new(&bytes);
        assert_eq!(r.read_se(), Some(want), "code_num {k}");
    }
}

#[test]
fn scaling_list_stops_at_a_zero_next_scale() {
    // delta -8 from 8 makes next_scale 0: the other entries are not coded.
    let bits = format!("{}1", se_bits(-8));
    let bytes = bits_to_bytes(&bits);
    let mut r = BitReader::new(&bytes);
    skip_scaling_list(&mut r, 3).unwrap();
    assert_eq!(
        r.read_bit(),
        Some(1),
        "the marker after the list is untouched"
    );
    // +1 then -9 returns next_scale to 0 on the second entry.
    let bits = format!("{}{}1", se_bits(1), se_bits(-9));
    let bytes = bits_to_bytes(&bits);
    let mut r = BitReader::new(&bytes);
    skip_scaling_list(&mut r, 3).unwrap();
    assert_eq!(r.read_bit(), Some(1));
    // Non-zero deltas read every entry.
    let bits = format!("{}0", "1".repeat(4));
    let bytes = bits_to_bytes(&bits);
    let mut r = BitReader::new(&bytes);
    skip_scaling_list(&mut r, 4).unwrap();
    assert_eq!(r.read_bit(), Some(0));
}

#[test]
fn max_dpb_frames_follows_table_a1() {
    let levels: [(u32, u32); 17] = [
        (10, 396),
        (11, 900),
        (12, 2376),
        (13, 2376),
        (20, 2376),
        (21, 4752),
        (22, 8100),
        (30, 8100),
        (31, 18000),
        (32, 20480),
        (40, 32768),
        (41, 32768),
        (42, 34816),
        (50, 110_400),
        (51, 184_320),
        (52, 184_320),
        (60, 696_320),
    ];
    for (level, mbs) in levels {
        // A frame of mbs/8 macroblocks holds eight (and a bit) of them.
        assert_eq!(
            max_dpb_frames(100, false, level, mbs / 8, 1),
            8,
            "level {level}"
        );
        assert_eq!(
            max_dpb_frames(100, false, level, mbs / 4, 1),
            4,
            "level {level}"
        );
    }
    assert_eq!(max_dpb_frames(100, false, 61, 87_040, 1), 8);
    assert_eq!(max_dpb_frames(100, false, 62, 87_040, 1), 8);
    assert_eq!(max_dpb_frames(100, false, 99, 4000, 1), 16, "unknown level");
    assert_eq!(max_dpb_frames(100, false, 40, 0, 1), 16, "empty frame");
}

#[test]
fn max_dpb_frames_level_1b() {
    assert_eq!(max_dpb_frames(66, false, 9, 99, 1), 4);
    assert_eq!(max_dpb_frames(66, true, 11, 99, 1), 4);
    assert_eq!(max_dpb_frames(77, true, 11, 99, 1), 4);
    assert_eq!(max_dpb_frames(88, true, 11, 99, 1), 4);
    assert_eq!(
        max_dpb_frames(66, false, 11, 99, 1),
        9,
        "set3 clear: level 1.1"
    );
    assert_eq!(
        max_dpb_frames(100, true, 11, 99, 1),
        9,
        "High profile has no 1b"
    );
}

#[test]
fn dts_info_frame_num_width_limit() {
    let ok = format!("1{}", sps_tail(12, None));
    assert_eq!(info_of(66, 40, &ok).map(|i| i.log2_max_frame_num), Some(16));
    let bad = format!("1{}", sps_tail(13, None));
    assert_eq!(info_of(66, 40, &bad), None);
}

#[test]
fn dts_info_poc_type_1_cycle_limit() {
    let sps = |cycle: u32| {
        let mut b = format!(
            "1{}{}0{}{}{}",
            ue_bits(0),
            ue_bits(1),
            se_bits(0),
            se_bits(0),
            ue_bits(cycle)
        );
        b += &"1".repeat(cycle as usize);
        b += &format!("{}0{}{}1000", ue_bits(1), ue_bits(0), ue_bits(0));
        b
    };
    assert!(info_of(66, 40, &sps(255)).is_some());
    assert_eq!(info_of(66, 40, &sps(256)), None);
}

#[test]
fn dts_info_scaling_matrix_list_sizes_and_count() {
    let lists = |present: &[usize], n: usize, vui: Option<&str>| {
        let mut b = format!("1{}{}{}0{}", ue_bits(1), ue_bits(0), ue_bits(0), "1");
        for i in 0..n {
            if present.contains(&i) {
                b += "1";
                b += &"1".repeat(if i < 6 { 16 } else { 64 });
            } else {
                b += "0";
            }
        }
        b + &sps_tail(0, vui)
    };
    let want = |reorder| SpsDtsInfo {
        reorder,
        log2_max_frame_num: 4,
        frame_mbs_only: true,
        separate_colour_plane: false,
        poc_lsb_bits: None,
        frame_period_ticks: None,
        size: Some((16, 16)),
    };
    // Lists 5 (16 entries) and 6 (64 entries): a mis-sized list shifts every later field.
    assert_eq!(info_of(100, 40, &lists(&[5, 6], 8, None)), Some(want(0)));
    // A stream that ends right after the 8th list flag is still complete.
    assert_eq!(info_of(100, 40, &lists(&[], 8, None)), Some(want(0)));
}

#[test]
fn dts_info_separate_colour_plane_and_444_scaling_lists() {
    let head = |plane: &str, scaling: &str| {
        format!(
            "1{}{plane}{}{}0{scaling}",
            ue_bits(3),
            ue_bits(0),
            ue_bits(0)
        )
    };
    let plane = |p| info_of(100, 40, &(head(p, "0") + &sps_tail(0, None))).unwrap();
    assert!(plane("1").separate_colour_plane);
    assert!(!plane("0").separate_colour_plane);
    // 4:4:4 codes twelve scaling list flags; the last one present holds 64 entries.
    let mut b = head("0", "1") + &"0".repeat(11) + "1" + &"1".repeat(64);
    b += &sps_tail(0, None);
    let i = info_of(100, 40, &b).unwrap();
    assert_eq!((i.reorder, i.log2_max_frame_num), (0, 4));
    // Four:two:zero codes only eight flags.
    let b = format!("1{}{}{}0{}", ue_bits(1), ue_bits(0), ue_bits(0), "1")
        + &"0".repeat(8)
        + &sps_tail(0, None);
    let i = info_of(100, 40, &b).unwrap();
    assert_eq!(
        (i.reorder, i.log2_max_frame_num, i.frame_mbs_only),
        (0, 4, true)
    );
}

#[test]
fn dts_info_vui_timing_gives_the_field_period() {
    let period = |t: Option<(u64, u64)>| {
        let v = vui_bits(t, None, None, None);
        info_of(66, 40, &format!("1{}", sps_tail(0, Some(&v))))
            .unwrap()
            .frame_period_ticks
    };
    assert_eq!(period(Some((1001, 60_000))), Some(3003));
    assert_eq!(period(Some((1, 11))), Some(16_364), "rounded to nearest");
    assert_eq!(period(Some((0, 60_000))), None);
    assert_eq!(period(Some((1001, 0))), None);
    assert_eq!(period(None), None);
}

#[test]
fn dts_info_vui_reorder_survives_hrd_and_low_delay_fields() {
    let reorder = |nal: Option<u32>, vcl: Option<u32>| {
        let v = vui_bits(None, nal, vcl, Some(2));
        info_of(66, 40, &format!("1{}", sps_tail(0, Some(&v))))
            .unwrap()
            .reorder
    };
    assert_eq!(reorder(None, None), 2);
    assert_eq!(reorder(Some(0), None), 2, "low_delay follows a NAL HRD");
    assert_eq!(reorder(None, Some(0)), 2, "low_delay follows a VCL HRD");
    assert_eq!(reorder(Some(1), Some(1)), 2);
    assert_eq!(reorder(Some(31), None), 2, "32 CPBs is the most");
    assert_eq!(
        reorder(Some(32), None),
        0,
        "33 CPBs is not an HRD: VUI abandoned"
    );
}

#[test]
fn a_slower_clip_after_a_faster_one_keeps_its_leading_b_pictures() {
    let mut pes: Vec<Packet> = (0..=5)
        .map(|k| {
            let (hdr, body) = if k == 0 { (0x65, 0x88) } else { (0x41, 0x98) };
            make_pes(vec![0, 0, 1, hdr, body, 0], Some(k * 1875))
        })
        .collect();
    let clip2 = [
        (0x65, 0x88, 4, 3),
        (0x41, 0x98, 7, 4),
        (0x01, 0x9C, 5, 5),
        (0x01, 0x9C, 6, 6),
        (0x61, 0x88, 10, 7),
        (0x01, 0x9C, 8, 8),
        (0x01, 0x9C, 9, 9),
        (0x41, 0x98, 13, 10),
    ];
    pes.extend(clip2.map(|(h, b, frame, dts)| pic_au_dts(h, b, frame, dts)));
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(frame_nos(&f[6..]), [4, 7, 5, 6, 10, 8, 9, 13]);
}

#[test]
fn leading_pictures_from_before_a_pts_wrap_are_still_leading() {
    let pes = [
        pic_au(0x61, 0x88, 2),
        make_pes(vec![0, 0, 1, 0x01, 0x9C, 0], Some((1i64 << 33) - 3750)),
        pic_au(0x01, 0x9C, 1),
        pic_au(0x41, 0x98, 5),
    ];
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(frame_nos(&f), [2, 5]);
}

#[test]
fn pictures_lost_after_a_gap_are_reported() {
    let mut p = H264Parser::new();
    let mut lost = pic_au(0x41, 0x98, 3);
    lost.discontinuity = true;
    let mut pes = vec![make_pes(vec![0, 0, 1, 0x65, 0x88, 0], Some(0)), lost];
    pes.extend(open_gop(3));
    for x in &pes {
        p.parse(x);
    }
    let (_, events) = crate::testlog::capture(|| p.flush());
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .collect();
    assert_eq!(warns.len(), 1);
    assert_eq!(warns[0].field("lost"), Some("2"));
}

// An AU of one coded slice whose header codes `pic_order_cnt_lsb` for `H264Sps::default()`.
fn poc_slice(hdr: u8, slice_type: u32, lsb: u32) -> Vec<u8> {
    let idr_pic_id = if hdr & 0x1F == 5 { "1" } else { "" };
    let bits = format!("1{}10000{idr_pic_id}{lsb:06b}1", ue_bits(slice_type));
    h264_nal(hdr, &bits_to_bytes(&bits))
}

// A B-pyramid GOP `I P Bref B B` with order counts `p, 4, 2, 6` after the I.
fn pyramid_gop(p_lsb: u32, pts: i64) -> Vec<Packet> {
    use crate::decode_ts::test_es::H264Sps;
    let mut first = vec![0, 0, 1];
    first.extend(H264Sps::default().nal());
    first.extend(poc_slice(0x65, 7, 0));
    let mut pes = vec![make_pes(first, Some(pts))];
    let rest = [(0x41, 5, p_lsb), (0x41, 6, 4), (0x01, 6, 2), (0x01, 6, 6)];
    pes.extend(rest.map(|(h, t, lsb)| make_pes(poc_slice(h, t, lsb), None)));
    pes
}

fn ps_reordered(pes: &[Packet]) -> Vec<AccessUnit> {
    let mut p = H264Parser::new().with_ps_reorder(true);
    let mut out: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    out.extend(p.flush());
    out
}

#[test]
fn ps_reorder_places_reference_b_pictures_by_their_order_count() {
    let mut pes = pyramid_gop(8, 0);
    pes.extend(pyramid_gop(8, 5 * 3750));
    assert_eq!(
        frame_nos(&ps_reordered(&pes)),
        [0, 4, 2, 1, 3, 5, 9, 7, 6, 8]
    );
}

#[test]
fn a_b_picture_with_an_intra_first_slice_is_a_b_picture() {
    let mixed = vec![0, 0, 1, 0x01, 0x88, 0, 0, 1, 0x01, 0x47, 0x00];
    let pes = [
        pic_au(0x61, 0x88, 3),
        make_pes(mixed, Some(3750)),
        pic_au(0x41, 0x98, 6),
    ];
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(frame_nos(&f), [3, 6]);
}

#[test]
fn an_oversized_parameter_set_is_not_repeated_at_every_keyframe() {
    let au1 = [
        h264_nal(0x67, &[0x11; 100 * 1024]),
        h264_nal(0x68, &[0x11]),
        h264_nal(0x65, &[0x88]),
    ]
    .concat();
    let mut p = H264Parser::new();
    let f1 = p.parse(&make_pes(au1, Some(0)));
    let f2 = p.parse(&make_pes(h264_nal(0x65, &[0x88]), Some(3750)));
    assert!(f1[0].data.len() > 100 * 1024);
    assert!(f2[0].data.len() < 1024, "got {}", f2[0].data.len());
}

#[test]
fn a_damaged_first_sps_is_replaced_by_a_good_one() {
    let au = |sps: Vec<u8>| [sps, h264_nal(0x68, &[0x11]), h264_nal(0x65, &[0x88])].concat();
    let mut good = vec![0, 0, 1];
    good.extend(sps_nal(66, 0, 30, &format!("1{}", sps_tail(0, None))));
    let mut p = H264Parser::new();
    p.parse(&make_pes(au(h264_nal(0x67, &[0x42])), Some(0)));
    p.parse(&make_pes(au(good), Some(3750)));
    assert_eq!(p.codec_private().expect("avcC")[3], 30);
}

#[test]
fn a_gap_on_a_pes_without_a_frame_marks_the_next_frame() {
    let mut aud = make_pes(vec![0, 0, 1, 0x09, 0xF0], None);
    aud.discontinuity = true;
    let pes = [
        make_pes(vec![0, 0, 1, 0x65, 0x88, 0], Some(0)),
        aud,
        pic_au(0x41, 0x98, 1),
    ];
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    assert_eq!(f.len(), 2);
    assert!(f[1].discontinuity);
}

#[test]
fn a_frame_without_a_timestamp_repeats_the_last_one() {
    let mut p = H264Parser::new();
    let idr = make_pes(vec![0, 0, 1, 0x65, 0x88, 0], Some(40 * 60 * 90_000));
    let first = p.parse(&idr);
    let next = p.parse(&make_pes(h264_nal(0x41, &[0x98]), None));
    assert_eq!(next[0].pts_ns, first[0].pts_ns);
}

#[test]
fn dts_info_reads_the_vui_behind_a_cropping_window() {
    let v = vui_bits(Some((1001, 60_000)), None, None, Some(2));
    let bits = format!(
        "1{}{}{}0{}{}101{}{}{}{}1{v}",
        ue_bits(0),
        ue_bits(2),
        ue_bits(1),
        ue_bits(119),
        ue_bits(67),
        ue_bits(0),
        ue_bits(0),
        ue_bits(0),
        ue_bits(4)
    );
    let info = info_of(66, 40, &bits).expect("SPS parses");
    assert_eq!(info.reorder, 2);
    assert_eq!(info.frame_period_ticks, Some(3003));
}

#[test]
fn short_gops_at_a_high_frame_rate_keep_their_leading_b_pictures() {
    let pictures = [
        (0x61, 0x88, 3, 0),
        (0x01, 0x9C, 1, 1),
        (0x01, 0x9C, 2, 2),
        (0x61, 0x88, 6, 3),
        (0x01, 0x9C, 4, 4),
        (0x01, 0x9C, 5, 5),
        (0x61, 0x88, 9, 6),
        (0x01, 0x9C, 7, 7),
        (0x01, 0x9C, 8, 8),
    ];
    let mut p = H264Parser::new();
    let got: Vec<i64> = pictures
        .into_iter()
        .flat_map(|(hdr, body, pts, dts)| {
            let mut pes = make_pes(vec![0, 0, 1, hdr, body, 0], Some(pts * 1800));
            pes.dts = (dts != pts).then_some(dts * 1800);
            p.parse(&pes)
        })
        .map(|f| f.pts_ns / 20_000_000)
        .collect();
    assert_eq!(got, [3, 6, 4, 5, 9, 7, 8]);
}

#[test]
fn ps_reorder_ignores_order_counts_that_do_not_advance() {
    // The P's count is damaged to -4: keep the order the picture types give.
    assert_eq!(
        frame_nos(&ps_reordered(&pyramid_gop(60, 0))),
        [0, 4, 1, 2, 3]
    );
}

#[test]
fn pictures_left_out_at_a_stream_start_are_not_a_warning() {
    let mut p = H264Parser::new();
    for x in &open_gop(0) {
        p.parse(x);
    }
    let (_, events) = crate::testlog::capture(|| p.flush());
    assert!(events.iter().all(|e| e.level != tracing::Level::WARN));
}

#[test]
fn a_flag_on_the_resumed_keyframe_alone_is_not_reported_as_loss() {
    let mut p = H264Parser::new();
    let mut pes = vec![make_pes(vec![0, 0, 1, 0x65, 0x88, 0], Some(0))];
    pes.extend(open_gop(0).into_iter().skip(3));
    let mut next = open_gop(6);
    next[0].discontinuity = true;
    pes.extend(next);
    for x in &pes {
        p.parse(x);
    }
    let (_, events) = crate::testlog::capture(|| p.flush());
    assert!(events.iter().all(|e| e.level != tracing::Level::WARN));
}

// One field picture for `H264Sps { frame_mbs_only: false, .. }`; `pts` in 25 Hz fields.
fn field_pes(
    sps: bool,
    hdr: u8,
    slice_type: u32,
    frame_num: u32,
    bottom: bool,
    pts: i64,
) -> Packet {
    use crate::decode_ts::test_es::H264Sps;
    let mut d = Vec::new();
    if sps {
        d.extend([0, 0, 1]);
        let field_sps = H264Sps {
            frame_mbs_only: false,
            ..H264Sps::default()
        };
        d.extend(field_sps.nal());
    }
    let bits = format!(
        "1{}1{frame_num:04b}1{}1",
        ue_bits(slice_type),
        u8::from(bottom)
    );
    d.extend(h264_nal(hdr, &bits_to_bytes(&bits)));
    make_pes(d, Some(pts * 1_800))
}

// An open GOP of field pictures: the I/second field, two leading B pairs, then a P pair.
fn field_open_gop(second_type: u32) -> Vec<Packet> {
    vec![
        field_pes(true, 0x61, 7, 0, false, 4),
        field_pes(false, 0x61, second_type, 0, true, 5),
        field_pes(false, 0x01, 6, 1, false, 0),
        field_pes(false, 0x01, 6, 1, true, 1),
        field_pes(false, 0x01, 6, 1, false, 2),
        field_pes(false, 0x01, 6, 1, true, 3),
        field_pes(false, 0x41, 5, 1, false, 8),
        field_pes(false, 0x41, 5, 1, true, 9),
    ]
}

fn field_nos(pes: &[Packet]) -> Vec<i64> {
    let mut p = H264Parser::new();
    pes.iter()
        .flat_map(|x| p.parse(x))
        .map(|f| f.pts_ns / 20_000_000)
        .collect()
}

// An I field after a P field that cannot decode is still where the stream can start.
#[test]
fn an_i_field_after_a_dropped_p_field_is_kept() {
    let pes = [
        field_pes(true, 0x61, 5, 0, false, 0),
        field_pes(false, 0x61, 7, 0, true, 1),
    ];
    assert_eq!(field_nos(&pes), [1]);
}

#[test]
fn a_field_coded_open_gop_drops_both_fields_of_each_leading_b() {
    for second_type in [5, 7] {
        assert_eq!(
            field_nos(&field_open_gop(second_type)),
            [4, 5, 8, 9],
            "second field of slice type {second_type}"
        );
    }
}

// A lost B field leaves its other field waiting; the next I field is not its pair.
#[test]
fn a_lost_b_field_does_not_pair_with_the_next_i_field() {
    let mut pes = vec![
        field_pes(true, 0x61, 7, 0, false, 0),
        field_pes(false, 0x61, 5, 0, true, 1),
        field_pes(false, 0x41, 5, 1, false, 6),
        field_pes(false, 0x41, 5, 1, true, 7),
        field_pes(false, 0x01, 6, 2, true, 3),
        field_pes(false, 0x61, 7, 2, false, 10),
        field_pes(false, 0x61, 5, 2, true, 11),
        field_pes(false, 0x01, 6, 3, false, 8),
        field_pes(false, 0x01, 6, 3, true, 9),
    ];
    pes[4].discontinuity = true;
    assert_eq!(field_nos(&pes), [0, 1, 6, 7, 3, 10, 11]);
}

#[test]
fn a_level_too_low_for_the_picture_infers_the_largest_dpb() {
    use crate::decode_ts::test_es::H264Sps;
    // 120x68 = 8160 macroblocks against level 3.0's MaxDpbMbs of 8100.
    let sps = H264Sps {
        level_idc: 30,
        ..H264Sps::default()
    };
    assert_eq!(parse_sps_dts_info(&sps.nal()).unwrap().reorder, 16);
    assert_eq!(max_dpb_frames(100, false, 30, 8100, 1), 1);
}

// A broken first SPS is parsed once, not again at every changed one.
#[test]
fn an_unusable_first_sps_is_parsed_once() {
    let mut big = vec![0; 60_000];
    big.push(0x55);
    let mut au = h264_nal(0x67, &big);
    for i in 0..100 {
        au.extend(h264_nal(0x67, &[0x42, 0x00, 0x55 + (i % 2)]));
    }
    let len = au.len();
    SPS_PARSED_BYTES.with(|c| c.set(0));
    H264Parser::new().parse(&make_pes(au, Some(0)));
    let parsed = SPS_PARSED_BYTES.with(|c| c.get());
    assert!(parsed <= 3 * len, "{parsed} bytes parsed of {len}");
}

// Data lost between two fields leaves the second on its own: it is judged and flagged.
#[test]
fn a_gap_between_two_fields_breaks_the_pair() {
    let mut pes = field_open_gop(5);
    pes[1].discontinuity = true;
    let mut p = H264Parser::new();
    let f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    let second = f.iter().find(|f| f.pts_ns == 100_000_000).expect("kept");
    assert!(second.discontinuity);
}

// A frame (`field` None) or field picture of a PAFF stream; `pts` and `dts` in ticks.
fn paff_pes(
    sps: bool,
    hdr: u8,
    slice_type: u32,
    frame_num: u32,
    field: Option<bool>,
    pts: i64,
    dts: i64,
) -> Packet {
    use crate::decode_ts::test_es::H264Sps;
    let mut d = Vec::new();
    if sps {
        d.extend([0, 0, 1]);
        let field_sps = H264Sps {
            frame_mbs_only: false,
            ..H264Sps::default()
        };
        d.extend(field_sps.nal());
    }
    let structure = match field {
        None => "0".to_string(),
        Some(bottom) => format!("1{}", u8::from(bottom)),
    };
    let bits = format!("1{}1{frame_num:04b}{structure}1", ue_bits(slice_type));
    d.extend(h264_nal(hdr, &bits_to_bytes(&bits)));
    Packet {
        dts: (dts != pts).then_some(dts),
        ..make_pes(d, Some(pts))
    }
}

// The frame period is a frame's, also when the stream holds field pairs.
#[test]
fn a_frame_picture_before_an_open_gop_in_a_paff_stream_is_not_a_join() {
    let (top, bottom) = (Some(false), Some(true));
    let pes: Vec<Packet> = [
        (0x65, 7, 0, None, 2, 0),
        (0x41, 5, 1, top, 8, 2),
        (0x41, 5, 1, bottom, 9, 3),
        (0x01, 6, 2, None, 4, 4),
        (0x01, 6, 2, None, 6, 6),
        (0x61, 7, 2, None, 14, 8),
        (0x01, 6, 3, None, 10, 10),
        (0x01, 6, 3, None, 12, 12),
        (0x41, 5, 3, None, 20, 14),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (hdr, st, n, field, pts, dts))| {
        paff_pes(i == 0, hdr, st, n, field, pts * 1_800, dts * 1_800)
    })
    .collect();
    assert_eq!(field_nos(&pes), [2, 8, 9, 4, 6, 14, 10, 12, 20]);
}

// A stream alternating two oversized sets is reported once, not at every change.
#[test]
fn alternating_oversized_parameter_sets_warn_once() {
    let (_, events) = crate::testlog::capture(|| {
        let mut parser = H264Parser::new();
        for i in 0..6u8 {
            let mut data = h264_nal(0x68, &[0xCE + i % 2; 5000]);
            data.extend(h264_nal(0x65, &[0x88, 0x80]));
            parser.parse(&make_pes(data, Some(90_000 + i64::from(i) * 3_600)));
        }
    });
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .filter(|e| e.message().contains("oversized parameter set"))
        .count();
    assert_eq!(warns, 1);
}

// An I field half a period after the P field it pairs with is no join, and that half-frame
// step is no frame period: the next whole frame is not a join either.
#[test]
fn an_i_field_paired_with_a_p_field_does_not_halve_the_frame_period() {
    const F: i64 = 3003;
    const H: i64 = 1501;
    let (top, bottom) = (Some(false), Some(true));
    let pes: Vec<Packet> = [
        (0x65, 7, 0, None, F, 0),
        (0x41, 5, 1, top, 4 * F, F),
        (0x41, 5, 1, bottom, 4 * F + H, F + H),
        (0x01, 6, 2, None, 2 * F, 2 * F),
        (0x01, 6, 2, None, 3 * F, 3 * F),
        (0x41, 5, 2, top, 7 * F, 4 * F),
        (0x61, 7, 2, bottom, 7 * F + H, 4 * F + H),
        (0x01, 6, 3, None, 5 * F, 5 * F),
        (0x01, 6, 3, None, 6 * F, 6 * F),
        (0x61, 7, 3, None, 10 * F, 7 * F),
        (0x01, 6, 4, None, 8 * F, 8 * F),
        (0x01, 6, 4, None, 9 * F, 9 * F),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (hdr, st, n, field, pts, dts))| paff_pes(i == 0, hdr, st, n, field, pts, dts))
    .collect();
    assert_eq!(field_nos(&pes).len(), 12);
}

// Tiny keyframes must not each repeat kilobytes of parameter sets.
#[test]
fn tiny_keyframes_do_not_multiply_the_parameter_sets() {
    let idr = h264_nal(0x65, &[0x88]);
    let first = [
        h264_nal(0x67, &[0x11; 4000]),
        h264_nal(0x68, &[0x11; 4000]),
        idr.clone(),
    ]
    .concat();
    crate::codec::tests::assert_tiny_keyframes_stay_small(&mut H264Parser::new(), first, idr);
}

#[test]
fn a_huge_parameter_set_is_not_kept_whole() {
    let au = [h264_nal(0x68, &[0x11; 1 << 20]), h264_nal(0x65, &[0x88])].concat();
    let mut parser = H264Parser::new();
    let frames = parser.parse(&make_pes(au, Some(0)));
    assert!(parser.pps.first.as_ref().is_some_and(|s| s.len() <= 65_536));
    assert!(parser.pps.cur.as_ref().is_some_and(|s| s.len() <= 65_536));
    assert!(parser.codec_private().is_none());
    assert!(
        frames[0].data.len() > 1 << 20,
        "the source's set is written"
    );
}

#[test]
fn a_keyframe_repeats_all_its_parameter_sets_or_none() {
    let idr = h264_nal(0x65, &[0x88]);
    let first = [
        h264_nal(0x67, &[0x11; 4000]),
        h264_nal(0x68, &[0x11; 100]),
        idr.clone(),
    ]
    .concat();
    crate::codec::tests::assert_repeats_all_sets_or_none(&mut H264Parser::new(), first, idr);
}

#[test]
fn an_mvc_anchor_is_read_from_the_first_nal_type_20() {
    let au = |nals: &[&[u8]]| {
        let mut out = Vec::new();
        for n in nals {
            out.extend_from_slice(&(n.len() as u32).to_be_bytes());
            out.extend_from_slice(n);
        }
        out
    };
    // anchor_pic_flag, then a non-IDR that is no anchor, then an IDR, then an SVC NAL.
    assert!(mvc_anchor(&au(&[&[0x14, 0x40, 0x00, 0x04]])));
    assert!(!mvc_anchor(&au(&[&[0x14, 0x40, 0x00, 0x00]])));
    assert!(mvc_anchor(&au(&[&[0x14, 0x00, 0x00, 0x00]])));
    assert!(!mvc_anchor(&au(&[&[0x14, 0x80, 0x00, 0x04]])));
    assert!(mvc_anchor(&au(&[&[0x18], &[0x14, 0x40, 0x00, 0x04]])));
    assert!(!mvc_anchor(&au(&[&[0x65, 0x00, 0x00, 0x04]])));
    assert!(!mvc_anchor(&[0, 0, 0, 9, 0x14]));
}

// The NAL types and PPS bodies of the picture `last` (its PPS and slice) behind an open GOP's
// I picture and two leading Bs, which are dropped, each with the PPS of `dropped`.
fn behind_dropped_pictures(
    mut p: H264Parser,
    dropped: [&[&[u8]]; 2],
    last: (&[&[u8]], u8, u8),
) -> (Vec<u8>, Vec<Vec<u8>>) {
    let au = |pps: &[&[u8]], hdr: u8, slice: u8, frame: i64| {
        let mut data: Vec<u8> = pps.iter().flat_map(|b| h264_nal(0x68, b)).collect();
        data.extend(h264_nal(hdr, &[slice, 0x11]));
        make_pes(data, Some(frame * 3750))
    };
    let mut first = h264_nal(0x67, &[0x42, 0x00, 0x1E, 0xAB]);
    first.extend(au(&[&[0xA1]], 0x61, 0x88, 3).data);
    let pes = [
        make_pes(first, Some(3 * 3750)),
        au(dropped[0], 0x01, 0x9C, 1),
        au(dropped[1], 0x01, 0x9C, 2),
        au(last.0, last.1, last.2, 6),
    ];
    let mut f: Vec<AccessUnit> = pes.iter().flat_map(|x| p.parse(x)).collect();
    f.extend(p.flush());
    assert_eq!(f.len(), 2, "both leading Bs are dropped");
    let bodies = h264_pps_bodies(&f[1].data);
    let bodies = bodies.into_iter().map(<[u8]>::to_vec).collect();
    (frame_nal_types(&f[1].data), bodies)
}

#[test]
fn a_pps_that_came_with_a_dropped_picture_goes_to_the_next_kept_one() {
    let b: &[u8] = &[0xB1, 0xB2];
    for reorder in [false, true] {
        let p = H264Parser::new().with_ps_reorder(reorder);
        let (types, pps) = behind_dropped_pictures(p, [&[b], &[b]], (&[b], 0x41, 0x98));
        assert_eq!(types, [8, 1], "reorder {reorder}");
        assert_eq!(pps, [b], "reorder {reorder}");
    }
}

#[test]
fn carried_parameter_sets_come_once_each_and_the_newest_last() {
    let (x, y, z): (&[u8], &[u8], &[u8]) = (&[0xB1], &[0xB2], &[0xB3]);
    let run = |dropped: [&[&[u8]]; 2], last: (&[&[u8]], u8, u8)| {
        behind_dropped_pictures(H264Parser::new(), dropped, last)
    };
    // The second B goes back to the first one's PPS.
    let dropped: [&[&[u8]]; 2] = [&[x], &[y, x]];
    assert_eq!(run(dropped, (&[], 0x41, 0x98)).1, [y, x]);
    assert_eq!(run(dropped, (&[z], 0x41, 0x98)).1, [y, x, z]);
    // A keyframe repeats the active one itself.
    let (types, pps) = run(dropped, (&[], 0x65, 0x88));
    assert_eq!(types, [8, 7, 8, 5]);
    assert_eq!(pps, [y, x]);
    // Together over the 4 KiB that may be repeated: the newest stays.
    let (big, bigger) = ([0x11; 3000], [0x22; 3000]);
    let dropped: [&[&[u8]]; 2] = [&[&big], &[&bigger]];
    assert_eq!(run(dropped, (&[], 0x41, 0x98)).1, [bigger]);
    // No more than 320 of them.
    let many: Vec<[u8; 2]> = (0..330u16)
        .map(|i| [0x80 | (i / 100) as u8, 1 + (i % 100) as u8])
        .collect();
    let bodies: Vec<&[u8]> = many.iter().map(|b| &b[..]).collect();
    let dropped: [&[&[u8]]; 2] = [&bodies, &[]];
    assert_eq!(run(dropped, (&[], 0x41, 0x98)).1, bodies[10..]);
}

#[test]
fn a_track_without_any_kept_picture_is_all_lost() {
    let mut p = H264Parser::new();
    // A PES without a picture is none that was kept.
    let sets = [h264_nal(0x68, &[0xA1]), h264_nal(0x68, &[0xA2])].concat();
    p.parse(&make_pes(sets, Some(0)));
    for n in 0..3 {
        assert!(p.parse(&pic_au(0x41, 0x98, n)).is_empty());
    }
    assert_eq!(p.lost_units(), 3);
    let (_, events) = crate::testlog::capture(|| p.flush());
    let lost: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .map(|e| e.field("lost"))
        .collect();
    assert_eq!(lost, [Some("3")]);
    // Ahead of a kept picture they are a stream start.
    assert_eq!(p.parse(&pic_au(0x61, 0x88, 3)).len(), 1);
    assert_eq!(p.lost_units(), 0);
}

// Two PPS ids, both redefined since the avcC: every keyframe has the active body of each, as a
// player goes back to the avcC there.
#[test]
fn a_keyframe_repeats_the_active_pps_of_every_id() {
    // An id of 0 is coded as 1, an id of 1 as 010.
    let (a0, a1, b0, b1, c1) = ([0xA1], [0x51], [0xB1], [0x52], [0x53]);
    let au = |pps: &[&[u8]], slice: [u8; 2]| {
        let mut data: Vec<u8> = pps.iter().flat_map(|b| h264_nal(0x68, b)).collect();
        data.extend(h264_nal(slice[0], &[slice[1], 0x11]));
        data
    };
    let (idr, p_slice) = ([0x65, 0x88], [0x41, 0x98]);
    let mut first = h264_nal(0x67, &[0x42, 0x00, 0x1E, 0xAB]);
    first.extend(au(&[&a0, &a1], idr));
    let mut parser = H264Parser::new();
    let mut pps_of = |n: i64, data: Vec<u8>| {
        let f = parser.parse(&make_pes(data, Some(n * 3750)));
        let mut bodies: Vec<u8> = h264_pps_bodies(&f[0].data).iter().map(|b| b[0]).collect();
        bodies.sort_unstable();
        bodies
    };
    assert_eq!(pps_of(0, first), [0x51, 0xA1]);
    assert_eq!(pps_of(1, au(&[&b0, &b1], idr)), [0x52, 0xB1]);
    assert_eq!(pps_of(2, au(&[], idr)), [0x52, 0xB1], "none in the source");
    assert_eq!(pps_of(3, au(&[&b0], p_slice)), [0u8; 0], "nothing new");
    assert_eq!(pps_of(4, au(&[&b0, &c1], idr)), [0x53, 0xB1], "one is new");
    assert_eq!(pps_of(5, au(&[&b0], idr)), [0x53, 0xB1]);
}

// A PES whose bytes are overwritten holds no NAL: its picture is lost, and the next frame says so.
#[test]
fn a_packet_without_a_start_code_is_a_lost_picture() {
    let mut p = primed();
    for data in [vec![0; 4000], vec![0x5A; 4000]] {
        assert!(p.parse(&make_pes(data, Some(3750))).is_empty());
    }
    // A delimiter alone is none.
    assert!(p.parse(&make_pes(h264_nal(0x09, &[0xF0]), None)).is_empty());
    assert_eq!(p.lost_units(), 2);
    assert!(p.parse(&pic_au(0x41, 0x98, 3))[0].discontinuity);
    assert!(!p.parse(&pic_au(0x41, 0x98, 4))[0].discontinuity);
}
