use super::*;
use crate::Packet;
use crate::test_util::{make_pes, pes_packet};

// Non-degenerate substream count/directory size test.
#[test]
fn mlp_num_substreams_is_the_top_nibble_of_major_sync_byte_16() {
    // Byte 16 of the major sync: top nibble is num_substreams, bottom nibble
    // is a different field, so it must not leak into the answer.
    for n in 0..16u8 {
        let mut ms = vec![0u8; 17];
        ms[16] = (n << 4) | 0x0F;
        assert_eq!(
            mlp_num_substreams(&ms),
            Some(n),
            "num_substreams is the high nibble only"
        );
    }
    // A major sync too short to contain byte 16 yields no answer — never a
    // defaulted count, which would arm the parity check against garbage.
    assert_eq!(mlp_num_substreams(&[0u8; 16]), None);
}

#[test]
fn mlp_substr_header_size_counts_the_extraword_entries() {
    // Directory entry: 2 bytes, plus 2 more when the entry's top bit
    // (extraword) is set. Build a 4-substream directory that mixes both.
    const HDR: usize = 4;
    let mut au = vec![0xAAu8; HDR];
    au.extend_from_slice(&[0x00, 0x11]); // plain          → 2
    au.extend_from_slice(&[0x80, 0x22, 0x01, 0x02]); // extraword → 4
    au.extend_from_slice(&[0x00, 0x33]); // plain          → 2
    au.extend_from_slice(&[0x80, 0x44, 0x03, 0x04]); // extraword → 4
    au.extend_from_slice(&[0xFFu8; 8]); // payload past the directory
    assert_eq!(
        mlp_substr_header_size(&au, HDR, 4),
        Some(12),
        "2 + 4 + 2 + 4"
    );

    // Same AU, fewer declared substreams → only that many entries counted.
    assert_eq!(mlp_substr_header_size(&au, HDR, 1), Some(2));
    assert_eq!(mlp_substr_header_size(&au, HDR, 2), Some(6));
    assert_eq!(mlp_substr_header_size(&au, HDR, 0), Some(0));

    // An all-plain directory is 2 bytes per substream.
    let plain = vec![0x00u8; HDR + 8];
    assert_eq!(mlp_substr_header_size(&plain, HDR, 4), Some(8));

    // A directory that runs past the AU has no answer: the parity window
    // would otherwise be placed over bytes that are not there.
    let truncated = &au[..HDR + 9];
    assert_eq!(mlp_substr_header_size(truncated, HDR, 4), None);
    assert_eq!(mlp_substr_header_size(&plain, HDR, 5), None);
}

fn make_truehd_unit(size_bytes: usize) -> Vec<u8> {
    let words = size_bytes / 2;
    let mut data = vec![0u8; size_bytes];
    data[0] = ((words >> 8) & 0x0F) as u8;
    data[1] = (words & 0xFF) as u8;
    data
}

// Make a synthetic major-sync AU pass the decodability gate (CRC + parity).
fn finalize_major_sync(au: &mut [u8]) {
    const MSHDR: usize = 28; // no extension (byte 25 clear)
    // num_substreams = 1 → major-sync byte 16 (AU[20]) top nibble.
    au[20] = (au[20] & 0x0F) | 0x10;
    // Substream directory entry at AU[4+MSHDR] = AU[32]: extraword flag clear.
    au[32] &= 0x7F;
    // Major-sync checksum, built EXACTLY as `mlp_major_sync_crc_ok` verifies it
    // (the MLP checksum16): swap_bytes(crc16_mlp(body)) ^ LE word before
    // the trailer, stored little-endian in the trailer.
    let body_end = 4 + MSHDR - 4; // AU[4..28]
    let crc = super::crc16_mlp(&au[4..body_end]).swap_bytes()
        ^ u16::from_le_bytes([au[body_end], au[body_end + 1]]);
    au[4 + MSHDR - 2] = (crc & 0xFF) as u8;
    au[4 + MSHDR - 1] = (crc >> 8) as u8;
    // Parity: choose the AU check nibble (AU[0] high bits) so the header +
    // directory fold to 0xF. The length low nibble (AU[0] low bits) is kept.
    let hi = au[0] & 0x0F;
    let p0 = (hi ^ au[1] ^ au[2] ^ au[3]) ^ (au[32] ^ au[33]);
    let c = ((p0 >> 4) ^ (p0 & 0x0F) ^ 0x0F) & 0x0F;
    au[0] = (c << 4) | hi;
}

/// Give a synthetic NON-major-sync AU a valid header parity nibble (1
/// substream, directory at AU[4..6]), so it passes the gate once a preceding
/// major sync has established `num_substreams`.
fn finalize_normal_parity(au: &mut [u8]) {
    au[4] &= 0x7F; // no extraword
    let hi = au[0] & 0x0F;
    let p0 = (hi ^ au[1] ^ au[2] ^ au[3]) ^ (au[4] ^ au[5]);
    let c = ((p0 >> 4) ^ (p0 & 0x0F) ^ 0x0F) & 0x0F;
    au[0] = (c << 4) | hi;
}

fn valid_major_sync() -> Vec<u8> {
    let mut u = make_truehd_unit(200);
    u[4..8].copy_from_slice(&0xF872_6FBAu32.to_be_bytes());
    finalize_major_sync(&mut u);
    u
}

fn valid_normal_au() -> Vec<u8> {
    let mut u = make_truehd_unit(200);
    finalize_normal_parity(&mut u);
    u
}

#[test]
fn corrupt_major_sync_drops_forward_to_next_valid() {
    // MLP state carries across AUs, so a corrupt AU is dropped FORWARD to the
    // next valid major sync. Sequence: valid MS, corrupt MS, normal AU, valid
    // MS — only the two valid syncs survive (the normal AU is poisoned collateral).
    let mut parser = TrueHdParser::new();
    let ms1 = valid_major_sync();
    let mut ms_bad = valid_major_sync();
    ms_bad[10] ^= 0xFF; // corrupt a CRC-covered header byte
    let normal = valid_normal_au(); // clean parity, but arrives mid-resync
    let ms2 = valid_major_sync();

    let mut data = ms1.clone();
    data.extend_from_slice(&ms_bad);
    data.extend_from_slice(&normal);
    data.extend_from_slice(&ms2);
    let mut frames = parser.parse(&make_pes(data, Some(90000)));
    frames.extend(parser.flush());

    assert_eq!(frames.len(), 2, "only the two valid major syncs survive");
    assert!(frames[0].keyframe && frames[1].keyframe);
    assert_eq!(
        parser.tally.dropped_frames(),
        2,
        "corrupt MS + poisoned normal AU"
    );
    assert_eq!(
        frames[1].pts_ns - frames[0].pts_ns,
        3 * AU_DURATION_NS,
        "the resumed major sync keeps its true timeline: a gap, not a shift"
    );
}

#[test]
fn discontinuity_resyncs_forward_to_next_major_sync() {
    // A discontinuity leaves MLP's cross-AU state stale, so it arms the same
    // drop-forward the corruption path uses: drop post-gap AUs until the next
    // CRC-valid major sync.
    let mut parser = TrueHdParser::new();

    // Establish a baseline so num_substreams is known and the gate is live.
    let mut pre = valid_major_sync();
    pre.extend_from_slice(&valid_normal_au());
    let pre_frames = parser.parse(&make_pes(pre, Some(90000)));
    assert_eq!(pre_frames.len(), 2, "baseline: major sync + one normal AU");

    // Post-gap PES: two normal AUs, then a valid major sync, then a normal AU.
    // `discontinuity: true` says packets were lost before this PES.
    let mut post = valid_normal_au();
    post.extend_from_slice(&valid_normal_au());
    post.extend_from_slice(&valid_major_sync());
    post.extend_from_slice(&valid_normal_au());
    let post_pes = Packet {
        discontinuity: true,
        ..pes_packet(0x1100, Some(90000 + 4 * 900), post)
    };
    let mut frames = parser.parse(&post_pes);
    frames.extend(parser.flush());

    // Only the major sync and the AU after it survive; the two leading
    // post-gap normal AUs are dropped for lack of a re-init point.
    assert_eq!(
        frames.len(),
        2,
        "resume only at the major sync + what follows it (got {})",
        frames.len()
    );
    assert!(
        frames[0].keyframe,
        "the first surviving post-gap frame MUST be a major sync (re-init \
             point), never a mid-stream AU"
    );
    assert!(
        !frames[1].keyframe,
        "the AU after the re-init point is a normal AU"
    );
    assert_eq!(
        parser.tally.dropped_frames(),
        2,
        "the two post-gap AUs before the major sync are dropped as collateral"
    );
    assert_eq!(parser.lost_units(), 0);
}

#[test]
fn crc_failed_head_major_sync_is_kept_not_track_killed() {
    // A checksum-failed major sync at stream head (no baseline yet) must NOT
    // arm drop-forward, or it silently drops the whole track.
    let mut parser = TrueHdParser::new();
    let mut ms_bad = valid_major_sync();
    ms_bad[10] ^= 0xFF; // break a checksum-covered header byte → checksum fails
    let mut data = ms_bad;
    for _ in 0..6 {
        data.extend_from_slice(&valid_normal_au());
    }
    let mut frames = parser.parse(&make_pes(data, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(
        frames.len(),
        7,
        "no baseline yet: the CRC-failed head major sync + all following AUs are \
             kept, not dropped (got {})",
        frames.len()
    );
    assert_eq!(
        parser.tally.dropped_frames(),
        0,
        "nothing dropped without a validated baseline to protect"
    );
}

#[test]
fn extended_major_sync_crc_validates_and_rejects() {
    // The extended header path (ms[25]&1 set); crc_tests pins `crc16_mlp` by known vectors.
    // n = 3 extension words → mshdr = 28 + 2 + 2*3 = 36.
    let n = 3usize;
    let mshdr = 28 + 2 + 2 * n;
    assert_eq!(mshdr, 36);
    let mut ms = vec![0u8; 40]; // slack past the 36-byte header
    // Non-trivial, varied body so the CRC is a meaningful function of it.
    for (i, b) in ms.iter_mut().enumerate().take(mshdr - 4) {
        *b = (0x37u8).wrapping_add((i as u8).wrapping_mul(0x53));
    }
    ms[..4].copy_from_slice(&MAJOR_SYNC);
    ms[25] |= 1; // extension flag → selects the extended header size
    ms[26] = (ms[26] & 0x0F) | ((n as u8) << 4); // extension word count in high nibble

    // The 2-byte "penultimate" word (between the CRC-covered body and the
    // trailer). Chosen non-zero and non-palindromic so the LE/BE distinction
    // is observable.
    ms[mshdr - 4] = 0x12;
    ms[mshdr - 3] = 0x34;

    // checksum16 = crc16_2D(body).swap_bytes() ^ le16(penultimate),
    // stored LITTLE-ENDIAN.
    let le_word = u16::from_le_bytes([ms[mshdr - 4], ms[mshdr - 3]]);
    let trailer = super::crc16_mlp(&ms[..mshdr - 4]).swap_bytes() ^ le_word;
    ms[mshdr - 2] = (trailer & 0xFF) as u8;
    ms[mshdr - 1] = (trailer >> 8) as u8;
    assert_ne!(
        ms[mshdr - 2],
        ms[mshdr - 1],
        "trailer bytes must differ so the LE/BE swap below is a real distinction"
    );

    // The extended header size is computed from ms[25]/ms[26].
    assert_eq!(
        mlp_major_sync_header_size(&ms),
        Some(mshdr),
        "extended header size = 28 + 2 + 2*n"
    );
    // The validator accepts it.
    assert!(
        mlp_major_sync_crc_ok(&ms, mshdr),
        "valid extended major-sync checksum must validate"
    );

    // A single corrupted body byte must be rejected.
    let mut corrupt = ms.clone();
    corrupt[10] ^= 0xFF;
    assert!(
        !mlp_major_sync_crc_ok(&corrupt, mshdr),
        "a corrupted extended major sync must be rejected"
    );

    // The SAME checksum stored big-endian must be rejected.
    let mut swapped = ms.clone();
    swapped.swap(mshdr - 2, mshdr - 1);
    assert!(
        !mlp_major_sync_crc_ok(&swapped, mshdr),
        "a big-endian-stored trailer must be rejected (little-endian is load-bearing)"
    );
}

#[test]
fn parity_failure_is_dropped() {
    // A normal AU whose header parity is broken (after a major sync sets
    // num_substreams) is undecodable → dropped.
    let mut parser = TrueHdParser::new();
    let ms1 = valid_major_sync();
    let mut bad = valid_normal_au();
    // A single-nibble flip: MLP's nibble-fold parity is blind
    // to a full-byte flip, which changes both nibbles equally and cancels.
    bad[2] ^= 0x01;
    let ms2 = valid_major_sync();
    let mut data = ms1;
    data.extend_from_slice(&bad);
    data.extend_from_slice(&ms2);
    let mut frames = parser.parse(&make_pes(data, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2, "the parity-broken AU is dropped");
    assert_eq!(parser.tally.dropped_frames(), 1);
    // The drop is a SILENCE GAP whose length is what the CLI reports as lost
    // audio: one AU = 40 samples at 48 kHz = 40/48000s = 833_333 ns. A count
    // without a rate-aware duration understates or invents the loss.
    assert_eq!(
        parser.tally.dropped_duration_ns(),
        833_333,
        "one dropped AU = 40 samples at 48 kHz"
    );
}

#[test]
fn transient_corruptions_do_not_poison_whole_track() {
    // Drop-forward must not amplify a couple of
    // transient errors into a false whole-track poison — even resync runs
    // past 200 AUs must leave the track un-poisoned and keep good audio after.
    let mut parser = TrueHdParser::new();
    let mut data = valid_major_sync();
    // Corruption #1 then a long run of normal AUs (all collateral-dropped
    // while resyncing — no major sync to re-init on).
    let mut bad1 = valid_normal_au();
    bad1[2] ^= 0x01; // single-nibble parity break
    data.extend_from_slice(&bad1);
    for _ in 0..210 {
        data.extend_from_slice(&valid_normal_au());
    }
    // A valid major sync resumes; the good AUs after it MUST be kept.
    data.extend_from_slice(&valid_major_sync());
    for _ in 0..5 {
        data.extend_from_slice(&valid_normal_au());
    }
    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert!(
        !parser.tally.is_poisoned(),
        "two transient errors must not poison the track"
    );
    // MS1 + resumed MS2 + the 5 good AUs after it survive.
    assert_eq!(
        frames.len(),
        7,
        "post-resync good audio is kept, not poisoned away"
    );
    assert!(
        parser.tally.dropped_frames() > 200,
        "the resync run was still counted for reporting"
    );
}

#[test]
fn corrupt_major_sync_rate_nibble_does_not_shift_pts() {
    // A corrupt major sync's rate nibble must NOT
    // refine au_duration_ns — the rate is only trustworthy after the CRC
    // validates, else the resumed 48kHz audio is shifted (not gapped).
    let mut parser = TrueHdParser::new();
    let ms1 = valid_major_sync(); // 48 kHz
    let mut ms_bad = valid_major_sync();
    // Set the rate nibble (top nibble of format_info = au[8]) to 0x8 (44.1k).
    // au[8] is CRC-covered, so this also breaks the major-sync CRC → corrupt.
    ms_bad[8] = (ms_bad[8] & 0x0F) | 0x80;
    let ms2 = valid_major_sync(); // 48 kHz
    let mut data = ms1;
    data.extend_from_slice(&ms_bad);
    data.extend_from_slice(&ms2);
    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(frames.len(), 2, "corrupt MS dropped; MS1 and MS2 survive");
    assert_eq!(
        frames[1].pts_ns - frames[0].pts_ns,
        2 * AU_DURATION_NS,
        "resumed audio keeps the 48 kHz cadence — the corrupt MS's 44.1k rate was ignored"
    );
}

#[test]
fn too_short_major_sync_does_not_clear_resync() {
    // While resyncing, a major sync too short to hold
    // (and CRC-validate) its header must NOT be treated as a clean resync
    // point — the runt is dropped and only a real validated major sync resumes.
    let mut parser = TrueHdParser::new();
    let ms1 = valid_major_sync();
    let mut bad = valid_normal_au();
    bad[2] ^= 0x01; // parity break → triggers resync
    // An 8-byte "major sync": length=4 words, sync at bytes 4..8, too short
    // to hold the 28-byte major-sync header.
    let runt = vec![0x00, 0x04, 0x00, 0x00, 0xF8, 0x72, 0x6F, 0xBA];
    let ms2 = valid_major_sync();
    let mut data = ms1;
    data.extend_from_slice(&bad);
    data.extend_from_slice(&runt);
    data.extend_from_slice(&ms2);
    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(frames.len(), 2, "the runt major sync did not resume decode");
    for f in &frames {
        assert_eq!(
            f.data.len(),
            200,
            "only the real 200-byte major syncs survive"
        );
    }
}

#[test]
fn au_shorter_than_directory_after_baseline_arms_resync() {
    // With a proven baseline, a 2-byte AU can't hold its substream directory:
    // it is corruption, so it is dropped and the next normal AU is dropped forward.
    let mut parser = TrueHdParser::new();
    let mut data = valid_major_sync();
    data.extend_from_slice(&[0x00, 0x01]);
    data.extend_from_slice(&valid_normal_au());
    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(frames.len(), 1, "runt AU and its follower are dropped");
    assert!(parser.tally.dropped_frames() >= 1);
}

#[test]
fn clean_truehd_stream_drops_nothing() {
    // A run of valid AUs passes untouched — zero false positives (the CRC and
    // parity are verified against real TrueHD output).
    let mut parser = TrueHdParser::new();
    let mut data = valid_major_sync();
    for _ in 0..5 {
        data.extend_from_slice(&valid_normal_au());
    }
    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(frames.len(), 6);
    assert_eq!(parser.tally.dropped_frames(), 0);
}

fn make_ac3_frame() -> Vec<u8> {
    // Minimal AC-3 frame: sync 0x0B77, fscod=0 (48kHz), frmsizecod=0 (64 words = 128 bytes)
    let mut data = vec![0u8; 128];
    data[0] = 0x0B;
    data[1] = 0x77;
    data[4] = 0x00; // fscod=0, frmsizecod=0
    data
}

#[test]
fn parse_empty_pes() {
    let mut parser = TrueHdParser::new();
    let pes = make_pes(Vec::new(), Some(0));
    assert!(parser.parse(&pes).is_empty());
}

#[test]
fn discontinuity_drops_truncated_partial() {
    // A partial TrueHD unit is buffered, then a concealed gap (PES marked
    // discontinuity) carries a fresh unit. The truncated partial must be
    // dropped — splicing it corrupts AU framing; PTS re-seeds from the post-gap PES.
    let mut parser = TrueHdParser::new();

    // PES 1: first 150 bytes of a 300-byte unit (length prefix says 300, only
    // 150 present) → held, nothing emitted.
    let partial = make_truehd_unit(300);
    let pes1 = make_pes(partial[..150].to_vec(), Some(90000));
    assert!(parser.parse(&pes1).is_empty(), "partial unit held");

    // Concealed gap: a fresh 200-byte unit at a forward PTS jump.
    let fresh = make_truehd_unit(200);
    let pes2 = Packet {
        discontinuity: true,
        ..pes_packet(0x1100, Some(180000), fresh.clone())
    };
    let mut frames = parser.parse(&pes2);
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 1, "exactly one clean unit across the gap");
    assert_eq!(
        frames[0].data.len(),
        200,
        "emitted unit is the fresh 200-byte one, not a 300-byte splice"
    );
    assert_eq!(
        frames[0].data, fresh,
        "unit bytes are the fresh post-gap unit"
    );
    assert_eq!(
        frames[0].pts_ns,
        pts_to_ns(180000),
        "cadence re-bases to the post-gap PTS across the cleared buffer"
    );
}

// A long zero-header run must be drained in ~1 call, not one 4-byte
// drain per header (each drain shifts the tail — O(run_len^2) otherwise).
#[test]
fn a_long_zero_word_run_is_drained_once_not_per_word() {
    const ZERO_WORDS: usize = 8192; // 32 KiB of zero headers
    let mut parser = TrueHdParser::new();
    let mut data = vec![0u8; ZERO_WORDS * 4];
    // A real unit follows, so the run has a clean end to detect.
    data.extend_from_slice(&make_truehd_unit(100));
    let pes = make_pes(data, Some(90000));
    let mut frames = parser.parse(&pes);
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 1, "the trailing real unit is still emitted");
    assert_eq!(frames[0].data.len(), 100);
    assert!(
        parser.zero_run_drains <= 2,
        "expected the whole zero run to be drained in ~1 call, got {} drains for {ZERO_WORDS} zero words",
        parser.zero_run_drains
    );
}

#[test]
fn parse_multiple_units_incrementing_pts() {
    let mut parser = TrueHdParser::new();
    let mut data = make_truehd_unit(100);
    data.extend_from_slice(&make_truehd_unit(120));
    let pes = make_pes(data, Some(90000));
    let mut frames = parser.parse(&pes);
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].data.len(), 100);
    assert!(!frames[0].keyframe, "no major sync, no keyframe");
    assert_eq!(frames[1].data.len(), 120);
    assert_eq!(frames[1].pts_ns - frames[0].pts_ns, AU_DURATION_NS);
}

#[test]
fn pes_pts_lagging_the_au_cadence_never_emits_backward() {
    // The per-AU cadence is sample-accurate, but a PES boundary
    // can carry a PTS that lags it slightly (muxer rounding jitter). An
    // unconditional reset would snap the next AU below the prior one: clamp forward-only.
    let mut parser = TrueHdParser::new();
    let au = make_truehd_unit(100);
    // PES1: three complete AUs at pts 90000 — buffer empties, cadence runs
    // ahead to 90000_ns + 3*AU_DURATION_NS.
    let mut d1 = au.clone();
    d1.extend_from_slice(&au);
    d1.extend_from_slice(&au);
    let mut frames = parser.parse(&make_pes(d1, Some(90000)));
    // PES2's PTS (90001) maps to fewer ns than the running cadence.
    frames.extend(parser.parse(&make_pes(au.clone(), Some(90001))));
    frames.extend(parser.flush());
    let (f1, f2) = frames.split_at(3);
    assert_eq!(f2.len(), 1);
    let last1 = f1[2].pts_ns;
    assert!(
        f2[0].pts_ns >= last1,
        "AU pts must not go backward when PES PTS lags the cadence: got {} after {}",
        f2[0].pts_ns,
        last1
    );
}

#[test]
fn clip_boundary_pts_reset_is_adopted_not_clamped() {
    // A non-seamless
    // clip boundary resets PES PTS near zero (large backward step, not
    // jitter) and must be ADOPTED raw, like DTS/AC-3, or audio strands at the prior tail.
    let mut parser = TrueHdParser::new();
    let au = make_truehd_unit(100);
    // Clip 1: an AU at PES PTS = 10s (90000 ticks/s → 900_000 ticks). Buffer
    // empties, so the next PES seeds a fresh base.
    let clip1_pts = 90_000 * 10; // 10 s in 90 kHz ticks
    let mut frames = parser.parse(&make_pes(au.clone(), Some(clip1_pts)));
    // Clip 2: PES PTS resets to 0 — 10 s backward, far beyond the 3 s
    // discontinuity threshold. Must be adopted, not clamped to the cadence.
    frames.extend(parser.parse(&make_pes(au.clone(), Some(0))));
    frames.extend(parser.flush());
    let (f1, f2) = frames.split_at(1);
    assert_eq!(f2.len(), 1);
    let last1 = f1[0].pts_ns;
    assert_eq!(last1, pts_to_ns(clip1_pts));
    assert_eq!(
        f2[0].pts_ns, 0,
        "clip-boundary PTS reset must be adopted raw (got {}, expected the \
             reset value 0 — clamping to the previous clip's cadence is the bug)",
        f2[0].pts_ns
    );
    assert!(
        f2[0].pts_ns < last1,
        "the reset frame must land below the previous clip's tail, not above it"
    );
}

#[test]
fn continuation_pes_pts_does_not_override_au_in_progress() {
    // An AU split across two PES packets: the first PES (pts 90000) begins
    // it, the second (pts 99999) merely continues it. The emitted AU must
    // keep the first PES's PTS, not the continuation's.
    let mut parser = TrueHdParser::new();
    let unit = make_truehd_unit(200);
    let mid = 100;

    let pes1 = make_pes(unit[..mid].to_vec(), Some(90000));
    assert!(parser.parse(&pes1).is_empty(), "AU held mid-assembly");

    // Continuation PES carries a later PTS that must be ignored for this AU.
    let pes2 = make_pes(unit[mid..].to_vec(), Some(99999));
    let mut frames = parser.parse(&pes2);
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data.len(), 200);
    assert_eq!(
        frames[0].pts_ns,
        pts_to_ns(90000),
        "AU keeps the PTS of the PES that began it, not the continuation PES"
    );
}

#[test]
fn new_au_after_empty_buffer_takes_new_pes_pts() {
    // After an AU fully drains (buffer empty), the next PES legitimately
    // seeds a fresh PTS base.
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(make_truehd_unit(200), Some(90000)));

    // Buffer is now empty; a new PES with a new PTS starts a new AU.
    frames.extend(parser.parse(&make_pes(make_truehd_unit(200), Some(180000))));
    frames.extend(parser.flush());
    let (f1, f2) = frames.split_at(1);
    assert_eq!(f1[0].pts_ns, pts_to_ns(90000));
    assert_eq!(f2.len(), 1);
    assert_eq!(
        f2[0].pts_ns,
        pts_to_ns(180000),
        "new AU after empty buffer adopts the new PES PTS"
    );
}

#[test]
fn zero_length_au_drains_full_header() {
    // A zero-length AU header (4 bytes) must be skipped whole. Draining only
    // 2 would misread the timing bytes (0x01 0x90 = 400 words = 800 bytes) as
    // a bogus length, stalling the parser waiting for bytes that never come.
    let mut parser = TrueHdParser::new();
    let mut data = vec![0x00, 0x00, 0x01, 0x90]; // length=0, timing=0x0190
    data.extend_from_slice(&make_truehd_unit(200));
    let mut frames = parser.parse(&make_pes(data, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 1, "real unit parses after zero-length header");
    assert_eq!(frames[0].data.len(), 200);
}

#[test]
fn unmappable_ac3_header_resyncs_not_stalls() {
    // A permanently unmappable 0x0B77 header (reserved fscod==3) must NOT
    // stall the parser: it resyncs (drains 2 bytes) so a clean unit behind it is emitted.
    let mut parser = TrueHdParser::new();
    // Unmappable AC-3-looking head: 0x0B77, byte4 fscod=3 (0xC0).
    let mut data = vec![0x0B, 0x77, 0x00, 0x00, 0xC0, 0x00];
    // A clean TrueHD AU follows.
    data.extend_from_slice(&make_truehd_unit(200));
    let mut frames = parser.parse(&make_pes(data, Some(90000)));
    assert!(parser.acc.is_empty(), "buffer fully consumed, no stall");
    frames.extend(parser.flush());
    assert_eq!(
        frames.len(),
        1,
        "TrueHD AU behind a bad header is recovered"
    );
    assert_eq!(frames[0].data.len(), 200);
}

#[test]
fn truehd_au_with_0b77_head_not_stolen_by_ac3() {
    // A TrueHD AU whose first two bytes are 0x0B 0x77 must NOT be misrouted
    // to the AC-3 path — the AC-3 size closes the boundary wrong; secondary
    // corroboration rejects it since the computed end isn't followed by a real sync.
    let mut parser = TrueHdParser::new();
    // 5870-byte AU starting with 0x0B 0x77. Byte 4 = 0x00 → AC-3 would
    // size it as fscod=0, frmsizecod=0 → 128 bytes. The bytes at offset 128
    // are zeros (next_words==0) → not corroborated → kept as TrueHD.
    let mut unit = vec![0u8; 5870];
    unit[0] = 0x0B; // 0xB high nibble of the 12-bit length, check nibble 0
    unit[1] = 0x77; // low byte of length 0xB77
    let mut frames = parser.parse(&make_pes(unit, Some(90000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 1, "0x0B77-headed TrueHD AU kept whole");
    assert_eq!(
        frames[0].data.len(),
        5870,
        "AU sized by TrueHD length, not AC-3 frame size"
    );
}

#[test]
fn codec_private_none() {
    let parser = TrueHdParser::new();
    assert!(parser.codec_private().is_none());
}

// Channel counts of the MLP 8ch (bits 0-12) and 6ch (bits 15-19) masks; a non-empty 8ch
// presentation wins, and bits outside both fields are no presentation.
#[test]
fn truehd_channels_counts_the_chosen_presentation() {
    for (format_info, want) in [
        (0x1F, Some(8)),      // 8ch: LR, C, LFE, LsRs, back-LR
        (0xF << 15, Some(6)), // 6ch only
        (1 << 0, Some(2)),    // L/R pair
        (1 << 1, Some(1)),    // C
        (1 << 2, Some(1)),    // LFE
        (1 << 7, Some(1)),
        (0x1FFF, Some(20)), // every 8ch bit
        (1 << 15, Some(2)),
        (0x1F << 15, Some(8)), // every 6ch bit
        (1 | (0x1F << 15), Some(2)),
        (0, None),
        (1 << 13, None),
        (1 << 20, None),
    ] {
        assert_eq!(
            truehd_channels(format_info),
            want,
            "format_info {format_info:#x}"
        );
    }
}

#[test]
fn truehd_lfe_reads_the_chosen_presentation() {
    assert_eq!(truehd_lfe(0x0F), 1, "8ch LFE bit");
    assert_eq!(truehd_lfe(0x100F), 2, "8ch LFE + LFE2");
    assert_eq!(truehd_lfe(0x4B), 0, "7.0 has no LFE");
    assert_eq!(truehd_lfe(0xF << 15), 1, "6ch LFE bit when 8ch is empty");
    assert_eq!(truehd_lfe(0x03 | (0xF << 15)), 0, "8ch wins over 6ch");
    assert_eq!(truehd_lfe(0x1B << 15), 0, "6ch mask with every bit but LFE");
    assert_eq!(truehd_lfe(0x04 << 15), 1, "6ch LFE bit alone");
    assert_eq!(truehd_lfe(0), 0);
}

// --- truehd_sync_info_from_stream: major-sync variant bit + scan ---

// The channel count of the first major sync in `data`, as the MKV writer reads it.
fn channels_in(data: &[u8]) -> Option<u8> {
    truehd_sync_info_from_stream(data).and_then(|s| truehd_channels(s.format_info))
}

fn rate_in(data: &[u8]) -> Option<u32> {
    truehd_sync_info_from_stream(data).and_then(|s| truehd_sample_rate_hz(s.format_info))
}

fn atmos_in(data: &[u8]) -> Option<bool> {
    truehd_sync_info_from_stream(data).and_then(|s| s.is_atmos)
}

#[test]
fn channels_from_stream_rejects_mlp_sync_0xfb() {
    // 0xF8726FBB is the MLP stream type, NOT TrueHD (0xF8726FBA). Its next
    // word holds quantization/MLP rate fields, not TrueHD's rate nibble +
    // channel masks; decoding it as TrueHD reads channels from unrelated bits.
    let mut data = vec![0x00];
    data.extend_from_slice(&0xF872_6FBBu32.to_be_bytes());
    data.extend_from_slice(&0x0000_001Fu32.to_be_bytes());
    assert_eq!(
        channels_in(&data),
        None,
        "an MLP (0xBB) major sync must not be decoded as TrueHD format_info"
    );
    // The same bytes under the TrueHD stream type DO decode.
    let mut data = vec![0x00];
    data.extend_from_slice(&0xF872_6FBAu32.to_be_bytes());
    data.extend_from_slice(&0x0000_001Fu32.to_be_bytes());
    assert_eq!(channels_in(&data), Some(8));
}

#[test]
fn mlp_sync_0xfb_yields_no_sample_rate_or_atmos() {
    // Same split for the shared scan: an MLP major sync must not produce a
    // TrueHD rate (bits 31..28 of an MLP header are a quantization code, not
    // the rate) nor an Atmos verdict.
    let mut data = vec![0x00];
    data.extend_from_slice(&0xF872_6FBBu32.to_be_bytes());
    // ratebits nibble 0x1 would decode as 96 kHz under the TrueHD layout.
    data.extend_from_slice(&0x1000_001Fu32.to_be_bytes());
    data.extend_from_slice(&[0x00; 12]);
    assert!(
        truehd_sync_info_from_stream(&data).is_none(),
        "no TrueHD sync info from an MLP major sync"
    );
    assert_eq!(rate_in(&data), None);
    // TrueHD stream type, identical trailing bytes → the rate IS decoded.
    let mut data = vec![0x00];
    data.extend_from_slice(&0xF872_6FBAu32.to_be_bytes());
    data.extend_from_slice(&0x1000_001Fu32.to_be_bytes());
    data.extend_from_slice(&[0x00; 12]);
    assert_eq!(rate_in(&data), Some(96000));
}

#[test]
fn channels_from_stream_none_without_major_sync() {
    // No major sync anywhere → None, no panic, scan terminates.
    let data = vec![0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];
    assert_eq!(channels_in(&data), None);
}

#[test]
fn channels_from_stream_too_short_for_format_info() {
    // Sync present but fewer than 8 bytes total → the `p + 8 <= len` guard
    // prevents reading format_info out of bounds → None.
    let data = 0xF872_6FBAu32.to_be_bytes().to_vec(); // 4 bytes only
    assert_eq!(channels_in(&data), None);
}

// --- AU length field: 12-bit mask, partial AU, is_major_sync keyframe ---

#[test]
fn au_length_uses_low_12_bits_only() {
    // unit_words = ((b0<<8)|b1) & 0xFFF. The top 4 bits of b0 (the MLP
    // check/access-unit nibble) must NOT inflate the length. b0 = 0xF1
    // (nibble 0xF, low 0x1), b1 = 0x00 → words = 0x100 = 256 → 512 bytes.
    let mut parser = TrueHdParser::new();
    let mut unit = vec![0u8; 512];
    unit[0] = 0xF1; // high nibble 0xF must be masked off
    unit[1] = 0x00;
    let mut f = parser.parse(&make_pes(unit, Some(90000)));
    f.extend(parser.flush());
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data.len(),
        512,
        "length sized from low 12 bits (0x100 words), nibble masked"
    );
}

#[test]
fn major_sync_variant_bit_also_keyframe() {
    // The restart-point check masks the low sync bit, so 0xF8726FBB (MLP)
    // counts as a major sync too — both types re-init the decoder, so both
    // are keyframes (format_info decode alone is 0xBA-only; see the sibling test).
    let mut parser = TrueHdParser::new();
    let mut unit = make_truehd_unit(200);
    unit[4..8].copy_from_slice(&0xF872_6FBBu32.to_be_bytes());
    finalize_major_sync(&mut unit);
    let f = parser.parse(&make_pes(unit, Some(90000)));
    assert_eq!(f.len(), 1);
    assert!(f[0].keyframe, "major-sync variant 0xFB also a keyframe");
}

#[test]
fn incomplete_au_waits_does_not_emit_short() {
    // The AU length declares more bytes than buffered → parser must wait, not
    // emit a truncated AU. words=300 (0x12C) → 600 bytes declared, only 100
    // present. 300 exercises both length bytes (high nibble 0x1, low 0x2C).
    let mut parser = TrueHdParser::new();
    let mut data = vec![0u8; 100];
    let words = 300usize;
    data[0] = ((words >> 8) & 0x0F) as u8; // 0x01
    data[1] = (words & 0xFF) as u8; // 0x2C → 300 words = 600 bytes
    let f = parser.parse(&make_pes(data, Some(90000)));
    assert!(
        f.is_empty(),
        "must not emit fewer bytes than the length field"
    );
    assert_eq!(parser.acc.len(), 100, "partial AU retained");
}

/// Largest AU the 12-bit length field can declare: 0xFFF words × 2.
const MAX_AU_BYTES: usize = 0xFFF * 2; // 8190

#[test]
fn buffer_stays_bounded_across_many_partial_pes() {
    // Malformed/never-completing input must keep the buffer bounded. The
    // bound that actually holds is MAX_AU_BYTES (8190), not MAX_TRUEHD_BUF —
    // asserting only `<= MAX_TRUEHD_BUF` is vacuous; assert the reachable ceiling instead.
    let mut parser = TrueHdParser::new();
    let mut worst = 0usize;
    for _ in 0..200 {
        let mut frag = vec![0u8; MAX_AU_BYTES - 1];
        frag[0] = 0xFF;
        frag[1] = 0xFF;
        let _ = parser.parse(&make_pes(frag, Some(0)));
        worst = worst.max(parser.acc.len());
        assert!(
            parser.acc.len() < MAX_AU_BYTES,
            "reassembly buffer exceeded the AU-length ceiling: {} >= {}",
            parser.acc.len(),
            MAX_AU_BYTES
        );
        assert!(
            parser.acc.len() <= MAX_TRUEHD_BUF,
            "reassembly buffer exceeded cap: {} > {}",
            parser.acc.len(),
            MAX_TRUEHD_BUF
        );
    }
    // The fixture must genuinely load the buffer, not self-drain: if this
    // trips, the test is measuring nothing.
    assert!(
        worst >= MAX_AU_BYTES - 8,
        "fixture must drive the buffer to the ceiling, peaked at {worst}"
    );
}

// --- ac3_boundary_corroborated: the AC-3-vs-TrueHD disambiguation ---

// A 128-byte AC-3 frame is corroborated by what follows it: the end of the buffer, fewer than
// 2 bytes (can't judge yet), an AC-3 sync or a non-zero TrueHD AU length. Zeros are neither.
#[test]
fn ac3_boundary_corroborated_by_what_follows() {
    for (case, len, next, frame_bytes, want) in [
        ("fills the buffer", 128, [0u8, 0], 128, true),
        ("longer than the buffer", 128, [0, 0], 200, true),
        ("AC-3 sync next", 130, [0x0B, 0x77], 128, true),
        (
            "TrueHD AU of 0x100 words next",
            130,
            [0x01, 0x00],
            128,
            true,
        ),
        ("zero length next", 130, [0, 0], 128, false),
        ("one trailing byte", 129, [0, 0], 128, true),
    ] {
        let mut buf = vec![0u8; len];
        for (b, n) in buf.iter_mut().skip(128).zip(next) {
            *b = n;
        }
        assert_eq!(ac3_boundary_corroborated(&buf, frame_bytes), want, "{case}");
    }
}

#[test]
fn ac3_frame_at_head_needs_more_when_buffer_short() {
    let ac3 = make_ac3_frame(); // 128 bytes
    let size = |bytes: &[u8]| {
        let mut p = TrueHdParser::new();
        p.acc.seed(bytes);
        p.ac3_frame_at_head()
    };
    // Too short to read the header, then a valid header whose frame is not all here.
    assert_eq!(size(&ac3[..5]), None);
    assert_eq!(size(&ac3[..100]), None);
    assert_eq!(size(&ac3), Some(128));
    // frmsizecod 55 is out of the table: resync, not wait.
    let mut bad = ac3.clone();
    bad[4] = 55;
    assert_eq!(size(&bad), Some(0));

    // An AC-3 frame split across PES is held, then skipped whole: the TrueHD unit that
    // follows it comes out intact.
    let mut parser = TrueHdParser::new();
    assert!(
        parser
            .parse(&make_pes(ac3[..100].to_vec(), Some(0)))
            .is_empty()
    );
    let mut rest = ac3[100..].to_vec();
    rest.extend_from_slice(&make_truehd_unit(200));
    let mut f = parser.parse(&make_pes(rest, None));
    f.extend(parser.flush());
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), 200);
}

// --- sample rate from the major-sync rate nibble ---

// `format_info` with given `ratebits` (top nibble) + a 7.1 8-channel
// mask (ch8 = 0x1F) in the low 13 bits, co-located in one real word.
fn format_info_with(ratebits: u32) -> u32 {
    ((ratebits & 0xF) << 28) | 0x1F
}

// The rate nibble against the per-AU duration: 40 samples at the 48 or 44.1 kHz family. An
// unlisted code yields no rate (the host keeps its container value) and the 48 kHz duration.
#[test]
fn rate_nibble_gives_sample_rate_and_au_duration() {
    for (ratebits, rate, duration) in [
        (0x0, Some(48000), 833_333),
        (0x1, Some(96000), 833_333),
        (0x2, Some(192000), 833_333),
        (0x8, Some(44100), 907_029),
        (0x9, Some(88200), 907_029),
        (0xA, Some(176400), 907_029),
        (0x3, None, 833_333),
        (0x7, None, 833_333),
        (0xB, None, 833_333),
        (0xC, None, 833_333),
        (0xD, None, 833_333),
        (0xE, None, 833_333),
        (0xF, None, 833_333),
    ] {
        let fi = format_info_with(ratebits);
        assert_eq!(truehd_sample_rate_hz(fi), rate, "ratebits {ratebits:#x}");
        assert_eq!(
            truehd_au_duration_ns(fi),
            duration,
            "ratebits {ratebits:#x}"
        );
    }
}

#[test]
fn parser_44k_major_sync_sets_907029_increment() {
    // Two AUs: the first carries a major sync with ratebits=0x8 (44.1 k).
    // After the parser reads it, the per-AU PTS increment must be 907_029.
    let mut parser = TrueHdParser::new();
    let mut a1 = make_truehd_unit(200);
    a1[4..8].copy_from_slice(&0xF872_6FBAu32.to_be_bytes()); // major sync
    a1[8..12].copy_from_slice(&format_info_with(0x8).to_be_bytes()); // 44.1 k
    finalize_major_sync(&mut a1);
    let mut a2 = make_truehd_unit(200);
    finalize_normal_parity(&mut a2);
    let mut data = a1;
    data.extend_from_slice(&a2);
    let frames = parser.parse(&make_pes(data, Some(90000)));
    assert_eq!(frames.len(), 2);
    assert_eq!(
        frames[1].pts_ns - frames[0].pts_ns,
        907_029,
        "44.1 k-family AU increments by 907_029 once the major sync is read"
    );
}

// --- Atmos detection from num_substreams (msync[16] >> 4) ---

// A demuxed chunk with one major sync of rate code `ratebits` whose byte 16 (from the 0xF8)
// has top nibble `num_substreams`, padded past that byte.
fn major_sync_with_substreams(ratebits: u32, num_substreams: u8) -> Vec<u8> {
    let mut data = vec![0x00, 0x00]; // leading junk; scan is byte-aligned
    let sync_off = data.len();
    data.extend_from_slice(&0xF872_6FBAu32.to_be_bytes()); // bytes [off..off+4]
    data.extend_from_slice(&format_info_with(ratebits).to_be_bytes());
    // Pad up to and including byte `sync_off + 16`.
    while data.len() <= sync_off + 16 {
        data.push(0x00);
    }
    data[sync_off + 16] = (num_substreams & 0xF) << 4;
    data
}

#[test]
fn atmos_false_when_three_substreams() {
    // num_substreams = 3 (plain 7.1 TrueHD) → byte 16 = 0x30 → not Atmos.
    let data = major_sync_with_substreams(0x0, 3);
    assert_eq!(atmos_in(&data), Some(false));
}

#[test]
fn atmos_none_when_au_too_short_for_substream_byte() {
    // Major sync present but the chunk ends before byte sync_off+16 → None,
    // never a false Atmos. Sync at offset 0; only format_info follows.
    let mut data = 0xF872_6FBAu32.to_be_bytes().to_vec();
    data.extend_from_slice(&format_info_with(0x0).to_be_bytes()); // 8 bytes total
    assert_eq!(atmos_in(&data), None);
}

#[test]
fn sync_info_combines_channels_rate_and_atmos() {
    // One scan yields all three facts: 7.1 channels, 96 kHz, 4 substreams.
    let data = major_sync_with_substreams(0x1, 4); // 96 kHz, 7.1
    let info = truehd_sync_info_from_stream(&data).expect("major sync found");
    assert_eq!(truehd_channels(info.format_info), Some(8));
    assert_eq!(truehd_sample_rate_hz(info.format_info), Some(96000));
    assert_eq!(info.is_atmos, Some(true));
}

/// Same rule for TrueHD: a unit spanning two packets belongs to the one
/// that carried its first byte.
#[test]
fn an_access_unit_carries_the_source_of_the_packet_it_began_in() {
    let mut parser = TrueHdParser::new();
    let unit = make_truehd_unit(512);

    let mut p1 = make_pes(unit[..200].to_vec(), Some(90_000));
    p1.source = Some(crate::SourcePos::at_byte(1_000));
    let first = parser.parse(&p1);
    assert!(first.is_empty(), "partial unit held");

    let mut p2 = make_pes(unit[200..].to_vec(), Some(180_000));
    p2.source = Some(crate::SourcePos::at_byte(9_000));
    let mut frames = parser.parse(&p2);
    frames.extend(parser.flush());
    assert!(!frames.is_empty(), "the completed unit is emitted");
    assert_eq!(
        frames[0].source.map(|s| s.byte),
        Some(1_000),
        "the unit belongs to the packet its FIRST byte came from"
    );
}

#[test]
fn major_sync_header_size_needs_every_declared_byte() {
    let ms = |len: usize, ext: bool, n: u8| {
        let mut v = vec![0u8; len];
        if len >= 4 {
            v[..4].copy_from_slice(&MAJOR_SYNC);
        }
        if ext && len > 26 {
            v[25] = 1;
            v[26] = n << 4;
        }
        v
    };
    assert_eq!(mlp_major_sync_header_size(&ms(27, false, 0)), None);
    assert_eq!(mlp_major_sync_header_size(&ms(28, false, 0)), Some(28));
    assert_eq!(mlp_major_sync_header_size(&ms(40, false, 0)), Some(28));
    // Extension flag: 28 + 2 + 2 * extensions.
    assert_eq!(mlp_major_sync_header_size(&ms(33, true, 2)), None);
    assert_eq!(mlp_major_sync_header_size(&ms(34, true, 2)), Some(34));
    assert_eq!(mlp_major_sync_header_size(&ms(30, true, 0)), Some(30));
}

#[test]
fn major_sync_crc_needs_the_whole_header_present() {
    let au = valid_major_sync();
    let ms = &au[4..32];
    assert!(
        mlp_major_sync_crc_ok(ms, 28),
        "exactly the header, nothing after"
    );
    assert!(!mlp_major_sync_crc_ok(&ms[..27], 28), "one byte short");
    assert!(!mlp_major_sync_crc_ok(ms, 3), "no room for a trailer");
    assert!(
        mlp_major_sync_crc_ok(&au[4..], 28),
        "bytes after the header are ignored"
    );
}

#[test]
fn au_parity_window_must_lie_inside_the_au() {
    // Header nibble check: [0x0F, 0, 0, 0] with an all-zero 2-byte directory folds to 0xF.
    let au = [0x0F, 0, 0, 0, 0, 0];
    assert!(mlp_parity_ok(&au, 4, 2));
    assert!(!mlp_parity_ok(&au[..5], 4, 2), "directory cut short");
    assert!(!mlp_parity_ok(&[0u8; 6], 4, 2), "nibbles that fold to zero");
    assert!(
        mlp_parity_ok(&[0x0F, 0, 0, 0, 0, 0, 9, 9], 4, 2),
        "trailing payload is outside"
    );
}

// After a gap the fragment's false length must not be followed past a real major sync.
#[test]
fn a_gap_inside_a_unit_relocks_at_the_next_major_sync() {
    let mut parser = TrueHdParser::new();
    let pre = [valid_major_sync(), valid_normal_au()].concat();
    parser.parse(&make_pes(pre, Some(90_000)));
    let mut data = vec![0x5F; 60];
    data.extend_from_slice(&valid_major_sync());
    for _ in 0..3 {
        data.extend_from_slice(&valid_normal_au());
    }
    let mut gap = make_pes(data, Some(99_000));
    gap.discontinuity = true;
    let frames = parser.parse(&gap);
    assert_eq!(frames.len(), 4);
    assert!(frames[0].keyframe);
    assert_eq!(frames[0].pts_ns, pts_to_ns(99_000));
    assert_eq!(parser.tally.dropped_frames(), 1);
}

#[test]
fn a_false_length_does_not_step_over_a_major_sync() {
    let mut bad = vec![0x55u8; 100];
    bad[0] = 0x11;
    bad[1] = 0x2C; // declares 600 bytes; parity fails
    let data = [
        valid_major_sync(),
        bad,
        valid_major_sync(),
        valid_normal_au(),
        valid_normal_au(),
    ]
    .concat();
    let mut parser = TrueHdParser::new();
    let frames = parser.parse(&make_pes(data, Some(90_000)));
    assert_eq!(frames.len(), 4);
    assert_eq!(frames[1].pts_ns, pts_to_ns(90_000) + 2 * AU_DURATION_NS);
    assert_eq!(parser.tally.dropped_frames(), 1);
}

#[test]
fn a_flagged_join_adopts_a_small_step_back() {
    let mut parser = TrueHdParser::new();
    parser.parse(&make_pes(valid_major_sync(), Some(1_080_000)));
    let data = [valid_major_sync(), valid_normal_au()].concat();
    let mut join = make_pes(data, Some(900_000));
    join.discontinuity = true;
    let frames = parser.parse(&join);
    assert_eq!(frames[0].pts_ns, pts_to_ns(900_000));
}

#[test]
fn a_poisoned_track_drops_every_later_unit() {
    let mut parser = TrueHdParser::new();
    for _ in 0..201 {
        parser.tally.record_drop(0, 0, 0, "test");
    }
    assert!(parser.tally.is_poisoned());
    let mut data = valid_major_sync();
    for _ in 0..3 {
        data.extend(valid_normal_au());
    }
    let mut frames = parser.parse(&make_pes(data, Some(90000)));
    frames.extend(parser.flush());
    assert!(frames.is_empty());
    assert_eq!(parser.tally.dropped_frames(), 205);
}

// A unit of `words` 16-bit words by its length field, 100 bytes long, failing parity.
fn unit_with_false_length(words: u16) -> Vec<u8> {
    let mut bad = vec![0x55u8; 100];
    bad[0] = 0x10 | (words >> 8) as u8;
    bad[1] = words as u8;
    bad
}

#[test]
fn a_major_sync_cut_by_the_packet_end_is_waited_for() {
    let ms = valid_major_sync();
    let first = [&ms[..], &unit_with_false_length(55), &ms[..12]].concat();
    let second = [&ms[12..], &valid_normal_au()].concat();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(first, Some(90_000)));
    frames.extend(parser.parse(&make_pes(second, None)));
    assert_eq!(frames.len(), 3);
    assert_eq!(parser.tally.dropped_frames(), 1);
}

#[test]
fn a_false_length_at_the_end_keeps_the_units_behind_it() {
    let bad = unit_with_false_length(300);
    let data = [
        valid_major_sync(),
        bad,
        valid_major_sync(),
        valid_normal_au(),
    ]
    .concat();
    for gap in [false, true] {
        let mut parser = TrueHdParser::new();
        let first = parser.parse(&make_pes(data.clone(), Some(90_000)));
        assert_eq!(first.len(), 1);
        let tail = if gap {
            let mut pes = make_pes(Vec::new(), None);
            pes.discontinuity = true;
            parser.parse(&pes)
        } else {
            parser.flush()
        };
        assert_eq!(tail.len(), 2, "gap: {gap}");
        assert_eq!(tail[0].pts_ns, pts_to_ns(90_000) + 2 * AU_DURATION_NS);
        assert_eq!(parser.tally.dropped_frames(), 1);
    }
}

#[test]
fn an_unfinished_unit_at_the_end_is_counted() {
    let data = [valid_major_sync(), unit_with_false_length(300)].concat();
    let mut parser = TrueHdParser::new();
    parser.parse(&make_pes(data, Some(90_000)));
    parser.flush();
    assert_eq!(parser.tally.dropped_frames(), 1);
}

// A stream that starts inside a unit: the fragment's bytes declare a length nothing proves.
#[test]
fn a_partial_unit_before_the_first_major_sync_is_skipped() {
    let mut tail = vec![0x55u8; 600];
    tail[..2].copy_from_slice(&[0x05, 0xDC]); // declares 3000 bytes
    let data = [tail, valid_major_sync(), valid_normal_au().repeat(20)].concat();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 21);
    assert_eq!(frames[0].data.len(), 200);
    assert!(frames[0].keyframe);
    assert_eq!(frames[0].pts_ns, pts_to_ns(90_000));
    assert_eq!(parser.tally.dropped_frames(), 0);
}

// `u` finalized with the timing byte that makes its first byte 0x0B.
fn headed_0b77(mut u: Vec<u8>, finalize: fn(&mut [u8])) -> Vec<u8> {
    for t in 0..=255 {
        u[3] = t;
        finalize(&mut u);
        if u[0] == 0x0B {
            break;
        }
    }
    assert_eq!(u[..2], [0x0B, 0x77]);
    u
}

// A major sync, then `big`, then a normal unit: all three come out whole.
fn assert_kept_between_units(big: Vec<u8>) {
    let data = [valid_major_sync(), big, valid_normal_au()].concat();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    let lens: Vec<usize> = frames.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [200, 5870, 200]);
    assert_eq!(parser.tally.dropped_frames(), 0);
}

#[test]
fn a_major_sync_unit_headed_0b77_is_kept() {
    let mut u = make_truehd_unit(5870);
    u[4..8].copy_from_slice(&0xF872_6FBAu32.to_be_bytes());
    assert_kept_between_units(headed_0b77(u, finalize_major_sync));
}

#[test]
fn a_unit_headed_0b77_is_not_cut_at_an_ac3_size() {
    let mut u = make_truehd_unit(5870);
    u[4..].fill(0x11);
    assert_kept_between_units(headed_0b77(u, finalize_normal_parity));
}

#[test]
fn damaged_major_syncs_behind_a_gap_are_counted() {
    let mut parser = TrueHdParser::new();
    let pre = [valid_major_sync(), valid_normal_au()].concat();
    parser.parse(&make_pes(pre, Some(90_000)));
    let mut ms_bad = valid_major_sync();
    ms_bad[10] ^= 0xFF;
    let post = [ms_bad.repeat(5), valid_major_sync()].concat();
    parser.parse(&Packet {
        discontinuity: true,
        ..make_pes(post, Some(180_000))
    });
    parser.flush();
    assert_eq!(parser.lost_units(), 5);
}

#[test]
fn two_byte_units_before_a_major_sync_are_not_frames() {
    let mut parser = TrueHdParser::new();
    let data = [[0x00, 0x01].repeat(50_000), valid_major_sync()].concat();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 1);
}

#[test]
fn one_packet_cannot_make_unbounded_frames() {
    let mut parser = TrueHdParser::new();
    let data = [0x00, 0x02, 0x00, 0x00].repeat(70_000);
    let frames = parser.parse(&make_pes(data, Some(90_000)));
    assert_eq!(frames.len(), 65_536);
    assert_eq!(parser.lost_units(), 1);
}

#[test]
fn drop_reason_labels_are_the_logged_names() {
    assert_eq!(DropReason::MajorSyncCrc.as_str(), "major-sync-crc");
    assert_eq!(DropReason::DirectoryOverrun.as_str(), "directory-overrun");
    assert_eq!(DropReason::Parity.as_str(), "parity");
    assert_eq!(DropReason::Length.as_str(), "length");
    assert_eq!(DropReason::Resync.as_str(), "resync");
    assert_eq!(DropReason::TrackPoisoned.as_str(), "track-poisoned");
    assert_eq!(DropReason::UnitLimit.as_str(), "unit-limit");
    assert_eq!(DropReason::BufferLimit.as_str(), "buffer-limit");
    assert_eq!(DropReason::Truncated.as_str(), "truncated");
    assert_eq!(DropReason::Zeros.as_str(), "zeros");
    assert_eq!(DropReason::NoFrame.as_str(), "no-frame");
}

// An MLP major sync has no extension flag: byte 25 belongs to the words its checksum covers.
#[test]
fn an_mlp_major_sync_has_no_header_extension() {
    let mut u = make_truehd_unit(200);
    u[4..8].copy_from_slice(&0xF872_6FBBu32.to_be_bytes());
    u[29] |= 1;
    finalize_major_sync(&mut u);
    let mut bad = valid_normal_au();
    bad[0] ^= 0x10;

    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes([&u[..], &bad, &u].concat(), Some(90_000)));
    frames.extend(parser.flush());
    assert_eq!(mlp_major_sync_header_size(&u[4..]), Some(28));
    assert_eq!(frames.len(), 2);
    assert_eq!(parser.tally.dropped_frames(), 1);
}

// A unit whose header parity fails.
fn parity_broken_au() -> Vec<u8> {
    let mut u = valid_normal_au();
    u[0] ^= 0x10;
    u
}

#[test]
fn a_short_zero_run_does_not_hide_the_next_major_sync() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    let data = [&sync[..], &parity_broken_au(), &[0, 0], &sync, &normal].concat();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    let got: Vec<Vec<u8>> = frames.into_iter().map(|f| f.data).collect();
    assert_eq!(got, [sync.clone(), sync, normal]);
}

#[test]
fn units_zeroed_by_damage_are_a_loss() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    // The PTS of the unit behind the zeros, and of the sync after it.
    let run = |third: i64, fourth: i64| {
        let mut parser = TrueHdParser::new();
        let head = [&sync[..], &normal, &normal].concat();
        let mut frames = parser.parse(&make_pes(head, Some(90_000)));
        frames.extend(parser.parse(&make_pes(vec![0; 600], Some(90_225))));
        frames.extend(parser.parse(&make_pes(normal.clone(), Some(third))));
        frames.extend(parser.parse(&make_pes(sync.clone(), Some(fourth))));
        frames.extend(parser.flush());
        let got: Vec<Vec<u8>> = frames.into_iter().map(|f| f.data).collect();
        (got, parser.lost_units())
    };
    // Time passed over the zeros: units were there, so wait for the next major sync.
    let (got, lost) = run(90_450, 90_525);
    assert_eq!(
        got,
        [sync.clone(), normal.clone(), normal.clone(), sync.clone()]
    );
    assert!(lost >= 1);
    // The zeros took no time: padding.
    let (got, lost) = run(90_225, 90_300);
    assert_eq!(got.len(), 5);
    assert_eq!(lost, 0);
    // More time than the zeros could hold: a pause, not lost units.
    let (got, lost) = run(105_225, 105_300);
    assert_eq!(got.len(), 5);
    assert_eq!(lost, 0);
}

#[test]
fn a_major_sync_with_a_damaged_length_is_not_a_frame() {
    let first = valid_major_sync();
    let mut damaged = valid_major_sync();
    (damaged[0], damaged[1]) = (damaged[0] & 0xF0, 10);
    let mut last = valid_major_sync();
    last[100] = 1;
    let data = [&first[..], &damaged, &last].concat();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    assert!(frames.iter().all(|f| f.data.len() != 20));
    assert_eq!(frames.last().map(|f| &f.data), Some(&last));
    assert!(parser.lost_units() >= 1);
}

// The units of several packets, one of them cut by a packet end and one behind a gap, land in
// the caller's list whole, in order and behind what it already holds.
#[test]
fn units_are_added_to_the_callers_list_byte_for_byte() {
    let unit = |mut u: Vec<u8>, mark: u8| {
        u[60] = mark;
        u
    };
    let units = [
        unit(valid_major_sync(), 1),
        unit(valid_normal_au(), 2),
        unit(valid_normal_au(), 3),
        unit(valid_major_sync(), 4),
        unit(valid_normal_au(), 5),
    ];
    let before = units[..3].concat();
    let (head, rest) = before.split_at(units[0].len() + 70);
    let mut parser = TrueHdParser::new();
    let mut out = Vec::new();
    parser.parse_into(make_pes(head.to_vec(), Some(90_000)), &mut out);
    parser.parse_into(make_pes(rest.to_vec(), Some(90_075)), &mut out);
    let gap = Packet {
        discontinuity: true,
        ..make_pes(units[3..].concat(), Some(180_000))
    };
    parser.parse_into(gap, &mut out);
    let got: Vec<&[u8]> = out.iter().map(|f| &f.data[..]).collect();
    assert_eq!(got, units);
    assert_eq!(out[0].pts_ns, pts_to_ns(90_000));
    assert_eq!(out[2].pts_ns, pts_to_ns(90_000) + 2 * AU_DURATION_NS);
    assert_eq!(out[3].pts_ns, pts_to_ns(180_000));
}

// The times of every frame that the packets `(data, pts)` give.
fn times_of(parser: &mut TrueHdParser, packets: Vec<(Vec<u8>, i64)>) -> Vec<i64> {
    let mut frames = Vec::new();
    for (data, pts) in packets {
        frames.extend(parser.parse(&make_pes(data, Some(pts))));
    }
    frames.extend(parser.flush());
    frames.iter().map(|f| f.pts_ns).collect()
}

// An AC-3 frame with a body and a good checksum.
fn sealed_ac3_frame() -> Vec<u8> {
    let mut f = make_ac3_frame();
    f[6..126].fill(0x11);
    let crc = crate::codec::crc::crc16_ansi(&f[2..126]);
    f[126..].copy_from_slice(&crc.to_be_bytes());
    f
}

#[test]
fn an_interleaved_ac3_packet_does_not_move_the_running_clock() {
    let mut parser = TrueHdParser::new();
    let packets = vec![
        ([valid_major_sync(), valid_normal_au()].concat(), 90_000),
        (make_ac3_frame(), 90_900),
        (valid_normal_au(), 90_150),
        // The units behind an AC-3 frame in one packet run on as well.
        ([make_ac3_frame(), valid_normal_au()].concat(), 91_800),
    ];
    let base = pts_to_ns(90_150);
    assert_eq!(
        times_of(&mut parser, packets),
        [
            pts_to_ns(90_000),
            pts_to_ns(90_000) + AU_DURATION_NS,
            base,
            base + AU_DURATION_NS,
        ]
    );
}

#[test]
fn the_first_truehd_packet_takes_the_clock_from_an_ac3_packet() {
    let mut parser = TrueHdParser::new();
    let packets = vec![(make_ac3_frame(), 90_900), (valid_major_sync(), 90_000)];
    assert_eq!(times_of(&mut parser, packets), [pts_to_ns(90_000)]);
}

// Padding, an AC-3 packet, then a unit in time: the AC-3 time is no proof of missing units.
#[test]
fn an_ac3_packet_behind_padding_is_no_loss() {
    let mut parser = TrueHdParser::new();
    let packets = vec![
        ([valid_major_sync(), vec![0; 200]].concat(), 90_000),
        (make_ac3_frame(), 90_900),
        (valid_normal_au(), 90_075),
    ];
    assert_eq!(times_of(&mut parser, packets).len(), 2);
    assert_eq!(parser.lost_units(), 0);
}

#[test]
fn a_packet_that_opens_with_a_unit_headed_0b77_sets_the_clock() {
    let mut big = make_truehd_unit(5870);
    big[4..].fill(0x11);
    let big = headed_0b77(big, finalize_normal_parity);
    let mut parser = TrueHdParser::new();
    let packets = vec![
        (valid_major_sync(), 90_000),
        ([big, valid_normal_au()].concat(), 180_000),
    ];
    let late = pts_to_ns(180_000);
    assert_eq!(
        times_of(&mut parser, packets),
        [pts_to_ns(90_000), late, late + AU_DURATION_NS]
    );
}

#[test]
fn a_late_timestamp_does_not_stay_in_the_clock() {
    let mut parser = TrueHdParser::new();
    let packets = vec![
        (valid_major_sync(), 90_000),
        (valid_normal_au(), 315_000),
        (valid_normal_au(), 90_150),
        (valid_normal_au(), 90_225),
        (valid_normal_au(), 90_300),
        (valid_normal_au(), 315_300),
    ];
    let late = pts_to_ns(315_000);
    assert_eq!(
        times_of(&mut parser, packets),
        [
            pts_to_ns(90_000),
            late,
            late + AU_DURATION_NS,
            late + AU_DURATION_NS + TICK_NS,
            late + AU_DURATION_NS + 2 * TICK_NS,
            // The clock itself went back: this time is ahead of it again.
            pts_to_ns(315_300),
        ]
    );
}

// Two times in a row over one unit early, on a clean track: the clock goes back to them, the units
// do not.
#[test]
fn units_close_up_where_the_clock_steps_back() {
    let sync = |n: usize| [valid_major_sync(), valid_normal_au().repeat(n - 1)].concat();
    let packets = crate::test_util::TRUEHD_EARLY_TIMES.map(|(n, pts)| (sync(n), pts));
    let mut parser = TrueHdParser::new();
    let base = pts_to_ns(90_000);
    let mut want: Vec<i64> = (0..6).map(|i| base + i * AU_DURATION_NS).collect();
    want.extend([want[5] + TICK_NS, pts_to_ns(90_450)]);
    let (times, events) = crate::testlog::capture(|| times_of(&mut parser, packets.into()));
    assert_eq!(times, want);
    let moved = events.iter().find(|e| e.message().contains("closer"));
    assert_eq!(moved.and_then(|e| e.field("units")), Some("1"));
    assert_eq!(parser.lost_units(), 0);
}

// The major sync that ends a damaged run starts in a packet of an earlier clip time.
#[test]
fn a_relock_in_a_packet_far_back_takes_its_time() {
    let first = [valid_major_sync(), unit_with_false_length(300)].concat();
    let second = [valid_major_sync(), valid_normal_au().repeat(40)].concat();
    let times = times_of(
        &mut TrueHdParser::new(),
        vec![(first, 900_000), (second, 450_000)],
    );
    let base = pts_to_ns(450_000);
    let mut want = vec![pts_to_ns(900_000)];
    want.extend((0..41).map(|i| base + i * AU_DURATION_NS));
    assert_eq!(times, want);
}

// An AC-3 packet timed the units behind it; the first time of a TrueHD packet is earlier.
#[test]
fn the_first_truehd_time_does_not_send_a_unit_back() {
    let mut parser = TrueHdParser::new();
    let packets = vec![
        ([make_ac3_frame(), valid_major_sync()].concat(), 90_900),
        (valid_normal_au(), 90_075),
        (valid_normal_au(), 91_050),
    ];
    let first = pts_to_ns(90_900);
    assert_eq!(
        times_of(&mut parser, packets),
        [first, first + TICK_NS, pts_to_ns(91_050)]
    );
}

#[test]
fn one_early_timestamp_does_not_move_the_clock() {
    let mut parser = TrueHdParser::new();
    let packets = vec![
        (valid_major_sync(), 90_000),
        (valid_normal_au(), 90_075),
        (valid_normal_au(), 45_000),
        (valid_normal_au(), 90_225),
        (valid_normal_au(), 45_000),
    ];
    let base = pts_to_ns(90_000);
    assert_eq!(
        times_of(&mut parser, packets),
        [
            base,
            base + AU_DURATION_NS,
            base + 2 * AU_DURATION_NS,
            pts_to_ns(90_225),
            pts_to_ns(90_225) + AU_DURATION_NS,
        ]
    );
}

#[test]
fn a_zero_run_of_odd_words_does_not_take_the_next_unit() {
    // A timing word, as real units have: the zeros end at the unit's length word.
    let timed = |mut u: Vec<u8>, finalize: fn(&mut [u8])| {
        u[2..4].copy_from_slice(&[0x12, 0x34]);
        finalize(&mut u);
        u
    };
    let sync = timed(valid_major_sync(), finalize_major_sync);
    let normal = timed(valid_normal_au(), finalize_normal_parity);
    for zeros in [2, 6] {
        for next in [&sync, &normal] {
            let data = [&sync[..], &vec![0; zeros], next, &normal].concat();
            let mut parser = TrueHdParser::new();
            let mut frames = parser.parse(&make_pes(data, Some(90_000)));
            frames.extend(parser.flush());
            let got: Vec<Vec<u8>> = frames.into_iter().map(|f| f.data).collect();
            assert_eq!(got, [sync.clone(), next.clone(), normal.clone()]);
            assert_eq!(parser.tally.dropped_frames(), 0);
        }
    }
}

#[test]
fn a_lock_without_a_timestamp_is_timed_at_the_next_major_sync() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    let mut parser = TrueHdParser::new();
    let first = [&sync[..], &normal].concat();
    let untimed = [
        &unit_with_false_length(300)[..],
        &sync,
        &normal,
        &normal,
        &normal[..100],
    ]
    .concat();
    let timed = [&normal[100..], &sync, &normal].concat();
    let mut frames = parser.parse(&make_pes(first, Some(90_000)));
    frames.extend(parser.parse(&make_pes(untimed, None)));
    frames.extend(parser.parse(&make_pes(timed, Some(99_000))));
    frames.extend(parser.flush());
    let times: Vec<i64> = frames.iter().map(|f| f.pts_ns).collect();
    let (base, late) = (pts_to_ns(90_000), pts_to_ns(99_000));
    assert_eq!(
        times,
        [
            base,
            base + AU_DURATION_NS,
            base + 3 * AU_DURATION_NS,
            base + 4 * AU_DURATION_NS,
            base + 5 * AU_DURATION_NS,
            base + 6 * AU_DURATION_NS,
            late,
            late + AU_DURATION_NS,
        ]
    );
}

#[test]
fn an_intact_ac3_frame_before_zeros_is_not_a_unit() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    let data = [&sync[..], &sealed_ac3_frame(), &[0; 4], &normal, &normal].concat();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(data, Some(90_000)));
    frames.extend(parser.flush());
    let got: Vec<Vec<u8>> = frames.into_iter().map(|f| f.data).collect();
    assert_eq!(got, [sync, normal.clone(), normal]);
    assert_eq!(parser.tally.dropped_frames(), 0);
}

#[test]
fn units_before_the_first_major_sync_are_dropped_without_a_loss() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(normal.repeat(2), Some(90_000)));
    let rest = [&sync[..], &normal].concat();
    frames.extend(parser.parse(&make_pes(rest, None)));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2);
    assert!(frames[0].keyframe);
    assert_eq!(frames[0].pts_ns, pts_to_ns(90_000) + 2 * AU_DURATION_NS);
    assert_eq!(parser.tally.dropped_frames(), 2);
    assert_eq!(parser.lost_units(), 0);
}

// No major sync ever comes: all units come out, in order, over a gap too.
#[test]
fn a_stream_without_a_major_sync_comes_out_whole() {
    let unit = |i: u16| {
        let mut u = make_truehd_unit(1000);
        u[500..502].copy_from_slice(&i.to_be_bytes());
        u
    };
    let units: Vec<Vec<u8>> = (0..700).map(unit).collect();
    let mut parser = TrueHdParser::new();
    let mut frames = Vec::new();
    for (i, u) in units.iter().enumerate() {
        let mut pes = make_pes(u.clone(), None);
        pes.discontinuity = i == 650;
        frames.extend(parser.parse(&pes));
    }
    frames.extend(parser.flush());
    let got: Vec<Vec<u8>> = frames.into_iter().map(|f| f.data).collect();
    assert_eq!(got, units);
    assert_eq!(parser.tally.dropped_frames(), 0);
}

#[test]
fn a_major_sync_with_bad_parity_behind_a_gap_is_counted() {
    let mut parser = TrueHdParser::new();
    parser.parse(&make_pes(valid_major_sync(), Some(90_000)));
    let mut bad = valid_major_sync();
    bad[0] ^= 0x10;
    let post = [bad, valid_normal_au(), valid_major_sync()].concat();
    let frames = parser.parse(&Packet {
        discontinuity: true,
        ..make_pes(post, Some(180_000))
    });
    assert_eq!(frames.len(), 1);
    assert_eq!(parser.lost_units(), 2);
}

// Zeros past the buffer limit that end in the first bytes of a major sync are kept for more
// data, then discarded.
#[test]
fn bytes_discarded_at_the_buffer_limit_are_a_loss() {
    let sync = valid_major_sync();
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(sync.clone(), Some(90_000)));
    let zeros = [vec![0; 300_002], sync[..5].to_vec()].concat();
    frames.extend(parser.parse(&Packet {
        discontinuity: true,
        ..make_pes(zeros, Some(180_000))
    }));
    assert!(parser.acc.is_empty());
    let next = [sync, valid_normal_au()].concat();
    frames.extend(parser.parse(&make_pes(next, Some(270_000))));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 3);
    assert_eq!(parser.lost_units(), 1);
}

// A zeroed unit between two good ones in one packet: the next packet's time tells it from
// padding.
#[test]
fn a_unit_zeroed_inside_a_packet_is_counted() {
    for (next, lost) in [(90_225, 1), (90_150, 0)] {
        let data = [valid_major_sync(), vec![0; 200], valid_normal_au()].concat();
        let mut parser = TrueHdParser::new();
        let packets = vec![(data, 90_000), (valid_normal_au(), next)];
        assert_eq!(times_of(&mut parser, packets).len(), 3, "next {next}");
        assert_eq!(parser.lost_units(), lost, "next {next}");
    }
}

#[test]
fn data_that_never_gives_a_unit_is_one_loss() {
    for (data, lost) in [(vec![0; 64], 1), (make_ac3_frame(), 1), (Vec::new(), 0)] {
        let mut parser = TrueHdParser::new();
        assert!(times_of(&mut parser, vec![(data, 90_000)]).is_empty());
        assert_eq!(parser.lost_units(), lost);
    }
}

// The major sync behind a gap proves the units before it undecodable, as one without a gap does.
#[test]
fn a_gap_does_not_send_on_units_before_the_first_major_sync() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    let mut parser = TrueHdParser::new();
    let mut frames = parser.parse(&make_pes(normal.repeat(3), Some(90_000)));
    let mut pes = make_pes([&sync[..], &normal].concat(), Some(180_000));
    pes.discontinuity = true;
    frames.extend(parser.parse(&pes));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 2);
    assert!(frames[0].keyframe);
    assert_eq!(frames[0].pts_ns, pts_to_ns(180_000));
}

#[test]
fn an_ac3_frame_behind_padding_does_not_move_the_clock() {
    let mut parser = TrueHdParser::new();
    let packets = vec![
        ([valid_major_sync(), valid_normal_au()].concat(), 90_000),
        ([vec![0; 4], make_ac3_frame()].concat(), 90_900),
        (valid_normal_au(), 90_150),
    ];
    let first = pts_to_ns(90_000);
    assert_eq!(
        times_of(&mut parser, packets),
        [first, first + AU_DURATION_NS, pts_to_ns(90_150)]
    );
}

// While the clock stands on the time of an AC-3 frame, padding is no missing unit either.
#[test]
fn padding_between_ac3_times_costs_no_unit() {
    let mut parser = TrueHdParser::new();
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    let packets = vec![
        ([&make_ac3_frame()[..], &sync, &normal].concat(), 90_000),
        ([&[0; 4][..], &make_ac3_frame(), &normal].concat(), 90_225),
    ];
    let first = pts_to_ns(90_000);
    assert_eq!(
        times_of(&mut parser, packets),
        [first, first + AU_DURATION_NS, pts_to_ns(90_225)]
    );
    assert_eq!(parser.lost_units(), 0);
}

// The packet of the major sync that ends a loss of framing opens with an AC-3 frame, maybe
// behind padding.
#[test]
fn a_lock_does_not_take_the_time_of_an_ac3_frame() {
    let (sync, normal) = (valid_major_sync(), valid_normal_au());
    for padding in [0, 4] {
        let mut parser = TrueHdParser::new();
        let mut frames = parser.parse(&make_pes([&sync[..], &normal].concat(), Some(90_000)));
        frames.extend(parser.parse(&make_pes(unit_with_false_length(300), Some(90_150))));
        let last = [&vec![0; padding][..], &make_ac3_frame(), &sync, &normal].concat();
        let mut last = make_pes(last, Some(90_900));
        last.dts = last.pts;
        frames.extend(parser.parse(&last));
        frames.extend(parser.flush());
        let (first, bad) = (pts_to_ns(90_000), pts_to_ns(90_150));
        let want = [
            first,
            first + AU_DURATION_NS,
            bad + AU_DURATION_NS,
            bad + 2 * AU_DURATION_NS,
        ];
        let got: Vec<i64> = frames.iter().map(|f| f.pts_ns).collect();
        assert_eq!(got, want, "padding {padding}");
    }
}
